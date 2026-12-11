"""Run the ready queue and subscribe to native leases without agent sessions."""

from contextlib import contextmanager
import json
import os
import sqlite3
from threading import Event, Lock, Thread
import time

import dispatch_queue as queue
from orchestrator import RemoteError, RunnerError, probe, remote
from scheduler import ACTIVE, TERMINAL, ScheduleError, encode, integer, one


@contextmanager
def workspace_lock(root):
    with (root / 'controller.lock').open('a+b') as handle:
        handle.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            raise ScheduleError('A controller already owns this workspace') from error
        yield


def pending(scheduler, batch=None):
    with scheduler.transaction() as db:
        rows = [dict(r) for r in db.execute('SELECT * FROM dispatch_job WHERE lease IS NULL ORDER BY id')
                if batch is None or r['batch'] == batch]
    return [{**row, 'spec': json.loads(row['spec']), 'blocked': json.loads(row['blocked'] or 'null')} for row in rows]


def leases(scheduler, batch=None, analysis=False):
    with scheduler.transaction() as db:
        batches = [r[0] for r in db.execute('SELECT id FROM batch WHERE closed=0 ORDER BY id')
                   if batch is None or r[0] == batch]
    for current in batches:
        with scheduler.transaction(current) as db:
            attempts = [dict(r) for r in db.execute('''SELECT a.lease,a.comparison,a.node,a.number,a.phase,a.seq,
                       a.request,a.result,a.package,d.id AS dispatch_id,p.event AS progress,e.kind,e.reason,
                       x.session AS executor,x.version AS execution_version,y.session AS analyst
                FROM ledger.attempt AS a LEFT JOIN dispatch_job AS d ON d.lease=a.lease
                LEFT JOIN lease_progress AS p ON p.lease=a.lease LEFT JOIN lease_attention AS e ON e.lease=a.lease
                LEFT JOIN ledger.assignment AS x ON x.role='execute' AND x.subject=a.comparison
                LEFT JOIN ledger.assignment AS y ON y.role='analysis' AND y.subject=a.lease
                WHERE a.phase IN ('leased','running','unknown')
                   OR (? AND a.phase IN ('finished','failed') AND a.verdict IS NULL)
                ORDER BY a.comparison,a.number''', (analysis,))]
            for attempt in attempts:
                spec = json.loads(attempt.pop('request'))
                attempt.update(batch=current, family=queue.family_of(db, current, attempt['comparison']),
                               commit=spec['job'].get('commit'), inputs=spec['job'].get('inputs', []),
                               mode=spec['mode'], gpu_uuid=spec['gpu_uuid'])
                for key in ('result', 'progress', 'package'):
                    attempt[key] = json.loads(attempt[key]) if attempt[key] else None
        yield from attempts


def report(scheduler, batch=None):
    result = {'pending': pending(scheduler, batch), 'active': [], 'analysis_pending': []}
    for row in leases(scheduler, batch, analysis=True):
        result['active' if row['phase'] in ACTIVE else 'analysis_pending'].append(row)
    return result


def rejection(error):
    try:
        return json.loads(str(error))
    except ValueError:
        return {'reason': str(error)}


class Controller:
    def __init__(self, scheduler, *, output=None, idle_seconds=15):
        self.scheduler = scheduler
        self.output = output or (lambda event: print(encode(event), flush=True))
        self.output_lock = Lock()
        self.stop = Event()
        self.wake = Event()
        self.idle_seconds = idle_seconds
        self.watchers = {}

    def emit(self, **event):
        with self.output_lock:
            self.output(event)

    def fill(self, on_claim):
        jobs = pending(self.scheduler)
        if not jobs:
            return
        candidates = list(dict.fromkeys(host for row in jobs for host in row['spec']['candidates']))
        facts = {item['node']: item for item in probe(self.scheduler, candidates)}
        for item in jobs:
            if self.stop.is_set():
                return
            batch, comparison, spec = item['batch'], item['comparison'], item['spec']
            try:
                lease = self.scheduler.claim(batch, comparison, None, None, spec['peak_mib'],
                                             [facts[host] for host in spec['candidates']], dispatch_id=item['id'])
            except ScheduleError as error:
                blocked = rejection(error)
                if blocked != item['blocked']:
                    with self.scheduler.transaction() as db:
                        db.execute('UPDATE dispatch_job SET blocked=? WHERE id=? AND lease IS NULL',
                                   (encode(blocked), item['id']))
                continue
            self.emit(event='claimed', batch=batch, comparison=comparison, family=spec['family'], **lease)
            on_claim(batch, lease['lease'])

    def attention(self, batch, lease, kind=None, reason=None):
        with self.scheduler.transaction(batch) as db:
            attempt = one(db, 'SELECT phase,node,comparison FROM ledger.attempt WHERE lease=?', (lease,), 'lease')
            if attempt['phase'] not in ACTIVE:
                return
            if kind:
                changed = db.execute('''INSERT INTO lease_attention VALUES (?,?,?) ON CONFLICT(lease)
                    DO UPDATE SET kind=excluded.kind,reason=excluded.reason
                    WHERE (kind<>'start_rejected' OR excluded.kind='start_rejected')
                      AND (kind<>excluded.kind OR reason<>excluded.reason)''', (lease, kind, reason)).rowcount
            else:
                changed = db.execute('DELETE FROM lease_attention WHERE lease=?', (lease,)).rowcount
        if changed and kind:
            self.emit(event='attention', batch=batch, lease=lease, node=attempt['node'],
                      comparison=attempt['comparison'], kind=kind, reason=reason)

    def launch_policy(self, batch, lease):
        with self.scheduler.transaction(batch) as db:
            row = one(db, '''SELECT a.comparison,a.seq,a.phase,d.id,e.kind,p.event FROM ledger.attempt AS a
                          LEFT JOIN dispatch_job AS d ON d.lease=a.lease
                          LEFT JOIN lease_attention AS e ON e.lease=a.lease
                          LEFT JOIN lease_progress AS p ON p.lease=a.lease WHERE a.lease=?''', (lease,), 'lease')
            owner = queue.owner(db, row['comparison'])
            if row['seq'] or row['phase'] == 'running' or row['event']:
                return 'lost', None
            if row['id'] is None or not owner or owner['session'] != queue.identity(lease):
                return 'manual', None
            if row['kind'] == 'start_rejected':
                return 'blocked', None
            return 'launch', owner

    def follow(self, batch, lease):
        action = 'reconcile'
        delay = 1
        rejected = None
        had_attention = True
        while not self.stop.is_set():
            try:
                row, remote_status = remote(self.scheduler, batch, action, lease, seconds=10, with_status=True)
                if row['phase'] not in ACTIVE:
                    self.emit(event='terminal', batch=batch, lease=lease, node=row['node'], phase=row['phase'])
                    return
                if remote_status == 'failed' and row['request'].get('retry_seq') == row['seq']:
                    self.stop.wait(self.idle_seconds)
                    action = 'reconcile'
                    continue
                if remote_status == 'not_started':
                    policy, owner = self.launch_policy(batch, lease)
                    if policy == 'launch' and rejected is None and not self.stop.is_set():
                        try:
                            row, remote_status = remote(self.scheduler, batch, 'start', lease, **owner, with_status=True)
                        except RunnerError as error:
                            rejected = str(error)
                            action = 'reconcile'
                            continue
                        if row['phase'] not in ACTIVE:
                            self.emit(event='terminal', batch=batch, lease=lease, node=row['node'], phase=row['phase'])
                            return
                    if remote_status == 'not_started':
                        if policy == 'lost':
                            self.scheduler.observe(batch, lease, {'status': 'unknown'}, after=row['seq'])
                            self.attention(batch, lease, 'missing_run', 'Runner has no record of the previously started lease')
                        elif policy == 'launch' and rejected is not None:
                            self.attention(batch, lease, 'start_rejected', rejected)
                        self.stop.wait(self.idle_seconds)
                        action = 'reconcile'
                        continue
                if remote_status == 'unknown' or remote_status in TERMINAL:
                    self.attention(batch, lease, 'unconfirmed', 'Runner has no new event confirming process state')
                    had_attention = True
                    action = 'reconcile'
                else:
                    if had_attention:
                        self.attention(batch, lease)
                        had_attention = False
                    action, delay, rejected = 'watch', 1, None
                    continue
            except (RemoteError, RunnerError, ScheduleError, OSError, sqlite3.OperationalError) as error:
                if rejected is None:
                    self.attention(batch, lease, 'reconcile', str(error))
                    had_attention = True
                action = 'reconcile'
            self.stop.wait(delay)
            delay = min(delay * 2, 30)

    def start_watch(self, batch, lease):
        if lease in self.watchers:
            return

        def worker():
            try:
                self.follow(batch, lease)
            except Exception as error:
                self.emit(event='listener_error', batch=batch, lease=lease, reason=str(error))
                self.stop.wait(2)
            finally:
                self.wake.set()

        thread = Thread(target=worker, name='lease-' + lease, daemon=True)
        self.watchers[lease] = thread
        thread.start()

    def run(self, seconds=None):
        if seconds is not None:
            integer(seconds, 'seconds')
        if not self.scheduler.path.is_file():
            raise ScheduleError('Initialize the workspace first')
        with workspace_lock(self.scheduler.root):
            deadline = time.monotonic() + seconds if seconds is not None else None
            try:
                while not self.stop.is_set():
                    self.wake.clear()
                    self.watchers = {lease: thread for lease, thread in self.watchers.items() if thread.is_alive()}
                    for attempt in leases(self.scheduler):
                        self.start_watch(attempt['batch'], attempt['lease'])
                    if deadline is not None and time.monotonic() >= deadline:
                        break
                    self.fill(self.start_watch)
                    wait = self.idle_seconds if deadline is None else min(self.idle_seconds, deadline - time.monotonic())
                    self.wake.wait(max(0, wait))
            except KeyboardInterrupt:
                pass
            finally:
                self.stop.set()
                for watcher in self.watchers.values():
                    watcher.join()
        return {'workspace': str(self.scheduler.root), 'stopped': True}


def dispatch_controller(scheduler, batch, payload):
    options = dict(payload)
    action = options.pop('action')
    if action == 'run':
        if batch is not None:
            raise ScheduleError('The controller runs for the whole workspace')
        return Controller(scheduler).run(**options)
    if action == 'status':
        return report(scheduler, batch)
    if batch is None:
        raise ScheduleError('Specify --batch for this controller action')
    operations = {'approve': queue.approve, 'register-derived': queue.register_derived,
                  'enqueue': queue.enqueue, 'drop': queue.drop}
    if action not in operations:
        raise ScheduleError('Unknown controller action')
    return operations[action](scheduler, batch, **options)
