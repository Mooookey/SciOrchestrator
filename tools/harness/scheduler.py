"""Local SQLite control plane for independently scheduled single-GPU jobs."""

from contextlib import closing, contextmanager
import json
from pathlib import Path, PurePosixPath
import re
import sqlite3
from uuid import uuid4


class ScheduleError(ValueError):
    pass


def encode(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def name(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', value):
        raise ScheduleError(f'Invalid identifier: {value!r}')
    return value


def integer(value, label, minimum=1):
    if type(value) is not int or value < minimum:
        raise ScheduleError(f'{label} must be an integer >= {minimum}')
    return value


def relative(value):
    if not isinstance(value, str) or not value or '\\' in value or ':' in value or (
            PurePosixPath(value).is_absolute() or any(p in ('', '.', '..') for p in value.split('/'))):
        raise ScheduleError(f'Invalid relative path: {value!r}')
    return value


def absolute(value):
    if not isinstance(value, str) or not PurePosixPath(value).is_absolute() or '..' in PurePosixPath(value).parts:
        raise ScheduleError(f'Use an absolute Linux path: {value!r}')
    return value


CONTROL = """
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS node(id TEXT PRIMARY KEY, config TEXT NOT NULL, state TEXT NOT NULL,
    revision INTEGER NOT NULL, power TEXT);
CREATE TABLE IF NOT EXISTS queue(id TEXT PRIMARY KEY, mode TEXT NOT NULL, paused INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS batch(id TEXT PRIMARY KEY, queue TEXT REFERENCES queue, closed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS routing(batch TEXT REFERENCES batch, comparison TEXT, queue TEXT NOT NULL REFERENCES queue,
    PRIMARY KEY(batch,comparison));
CREATE TABLE IF NOT EXISTS reservation(node TEXT PRIMARY KEY REFERENCES node, batch TEXT REFERENCES batch,
    comparison TEXT NOT NULL, queue TEXT NOT NULL REFERENCES queue, UNIQUE(batch,comparison));
CREATE TABLE IF NOT EXISTS occupancy(lease TEXT PRIMARY KEY, node TEXT NOT NULL REFERENCES node,
    batch TEXT NOT NULL REFERENCES batch, comparison TEXT NOT NULL, mode TEXT NOT NULL,
    peak INTEGER NOT NULL, gpu TEXT NOT NULL, disk INTEGER NOT NULL, UNIQUE(batch,comparison));
CREATE TABLE IF NOT EXISTS pending_storage(lease TEXT PRIMARY KEY, node TEXT NOT NULL REFERENCES node,
    batch TEXT NOT NULL REFERENCES batch, seal_bytes INTEGER NOT NULL, readback_bytes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS artifact_ref(lease TEXT, batch TEXT NOT NULL REFERENCES batch, comparison TEXT,
    PRIMARY KEY(lease,batch,comparison));
CREATE TABLE IF NOT EXISTS reclaiming(lease TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS session_batch(session TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batch);
"""

LEDGER = """
CREATE TABLE ledger.comparison(id TEXT PRIMARY KEY, recipe TEXT NOT NULL);
CREATE TABLE ledger.assignment(role TEXT, subject TEXT, session TEXT NOT NULL, version INTEGER NOT NULL,
    PRIMARY KEY(role,subject));
CREATE TABLE ledger.session_focus(session TEXT PRIMARY KEY, role TEXT NOT NULL, subject TEXT NOT NULL,
    FOREIGN KEY(role,subject) REFERENCES assignment);
CREATE TABLE ledger.attempt(lease TEXT PRIMARY KEY, comparison TEXT NOT NULL REFERENCES comparison,
    number INTEGER NOT NULL, node TEXT NOT NULL, queue TEXT NOT NULL, phase TEXT NOT NULL,
    seq INTEGER NOT NULL DEFAULT 0, request TEXT NOT NULL, result TEXT, verdict TEXT,
    evidence TEXT, package TEXT, receipt TEXT, released INTEGER NOT NULL DEFAULT 0,
    UNIQUE(comparison,number));
"""

ACTIVE = ('leased', 'running', 'unknown')
TERMINAL = ('finished', 'failed', 'cancelled')


def one(db, sql, args, label):
    value = db.execute(sql, args).fetchone()
    if value is None:
        raise ScheduleError(f'Unknown {label}')
    return value


def configured(config):
    for key in ('runtime', 'python', 'runner'):
        absolute(config[key])
    for key in ('outbox',):
        if key in config:
            absolute(config[key])
    for key in ('max_runs', 'vram_mib'):
        if key in config:
            integer(config[key], key)
    return config


def recipe(value):
    if not isinstance(value.get('steps'), list) or not value['steps']:
        raise ScheduleError('Supply an ordered list of steps')
    if ('repository' in value) != ('commit' in value):
        raise ScheduleError('Supply both repository and commit')
    if 'repository' in value:
        absolute(value['repository'])
        if not re.fullmatch(r'[0-9a-f]{40}|[0-9a-f]{64}', value['commit']):
            raise ScheduleError('Use a full Git commit')
    names = set()
    for step in value['steps']:
        step_name = name(step['name'])
        if step_name in names or not isinstance(step['argv'], list) or not step['argv'] or any(
                not isinstance(arg, str) or '\0' in arg for arg in step['argv']):
            raise ScheduleError('Steps need unique names and nonempty argv lists')
        names.add(step_name)
        for path in step.get('outputs', []):
            relative(path)
    for path in value.get('artifacts', []):
        relative(path)
    for item in value.get('inputs', []):
        absolute(item['path'])
        if not re.fullmatch(r'[a-f0-9]{64}', item['sha256']):
            raise ScheduleError('Input SHA-256 must be a full digest')
        if 'lease' in item:
            name(item['lease'])
    for key in ('output_bytes', 'package_bytes'):
        integer(value.get(key, 0), key, 0)
    if value.get('artifacts'):
        integer(value.get('package_bytes'), 'package_bytes')
    env = value.get('env', {})
    if not isinstance(env, dict) or any(not isinstance(v, str) for v in env.values()):
        raise ScheduleError('env must map names to strings')
    return value


class Scheduler:
    def __init__(self, workspace):
        self.root = Path(workspace).resolve()
        self.path = self.root / 'schedule.sqlite3'

    def init(self):
        self.root.mkdir(parents=True, exist_ok=True)
        with self.transaction() as db:
            db.execute("INSERT OR IGNORE INTO settings VALUES ('schema','1')")
        return {'workspace': str(self.root)}

    @contextmanager
    def transaction(self, batch=None, create=False):
        db = sqlite3.connect(self.path, timeout=15, uri=True)
        db.row_factory = sqlite3.Row
        try:
            db.execute('PRAGMA foreign_keys=ON')
            if db.execute('PRAGMA journal_mode').fetchone()[0] != 'delete':
                raise ScheduleError('Controller requires SQLite DELETE journaling')
            db.executescript(CONTROL)
            if batch is not None:
                path = self.root / 'batches' / (name(batch) + '.sqlite3')
                if create:
                    path.parent.mkdir(exist_ok=True)
                db.execute('ATTACH DATABASE ? AS ledger', (str(path) if create else path.as_uri() + '?mode=rw',))
                if db.execute('PRAGMA ledger.journal_mode').fetchone()[0] != 'delete':
                    raise ScheduleError('Batch ledger requires SQLite DELETE journaling')
            with db:
                db.execute('BEGIN IMMEDIATE')
                yield db
        finally:
            db.close()

    def nodes(self):
        with self.transaction() as db:
            return {row['id']: {**dict(row), 'config': json.loads(row['config'])}
                    for row in db.execute('SELECT * FROM node ORDER BY id')}

    def node(self, action, id=None, config=None):
        if action == 'list':
            return self.nodes()
        id = name(id)
        with self.transaction() as db:
            if action == 'register':
                db.execute("INSERT INTO node VALUES (?,?,'active',1,NULL)", (id, encode(configured(config))))
            else:
                old = one(db, 'SELECT * FROM node WHERE id=?', (id,), 'node')
                if action == 'update':
                    db.execute('UPDATE node SET config=?, revision=revision+1 WHERE id=?',
                               (encode(configured({**json.loads(old['config']), **config})), id))
                elif action == 'drain':
                    db.execute("UPDATE node SET state='draining' WHERE id=? AND state<>'retired'", (id,))
                elif action == 'resume':
                    if old['power'] and json.loads(old['power'])['stage'] != 'complete':
                        raise ScheduleError('Finish the power operation before resuming')
                    db.execute("UPDATE node SET state='active',power=NULL WHERE id=?", (id,))
                elif action == 'retire':
                    if old['state'] != 'draining' or self.node_busy(db, id):
                        raise ScheduleError('Drain computing, reservations and pending storage before retirement')
                    db.execute("UPDATE node SET state='retired' WHERE id=?", (id,))
                elif action != 'get':
                    raise ScheduleError('Unknown node action')
        return self.nodes()[id]

    @staticmethod
    def node_busy(db, node, include_storage=True):
        tables = ['occupancy', 'reservation', *(['pending_storage'] if include_storage else [])]
        return any(db.execute(f'SELECT 1 FROM {table} WHERE node=?', (node,)).fetchone() for table in tables)

    def open(self, batch, queue=None):
        with self.transaction(batch, create=True) as db:
            if not db.execute('SELECT 1 FROM batch WHERE id=?', (batch,)).fetchone():
                for statement in LEDGER.strip().split(';'):
                    if statement.strip():
                        db.execute(statement)
                db.execute('INSERT INTO batch(id,queue) VALUES (?,?)', (batch, queue))
        return {'batch': batch}

    @staticmethod
    def batch_open(db, batch):
        row = one(db, 'SELECT * FROM batch WHERE id=?', (batch,), 'batch')
        if row['closed']:
            raise ScheduleError('Batch is closed')
        return row

    def queue(self, action, id=None, **options):
        with self.transaction() as db:
            if action == 'list':
                return [dict(r) for r in db.execute('SELECT * FROM queue ORDER BY id')]
            id = name(id)
            if action in ('create', 'split'):
                if options.get('mode') not in ('shared', 'exclusive'):
                    raise ScheduleError('Queue mode must be shared or exclusive')
                db.execute('INSERT INTO queue VALUES (?,?,0)', (id, options['mode']))
            row = one(db, 'SELECT * FROM queue WHERE id=?', (id,), 'queue')
            if action == 'delete':
                db.execute('DELETE FROM queue WHERE id=?', (id,))
                return {'deleted': id}
            if action in ('update', 'pause', 'resume'):
                mode = options.get('mode', row['mode'])
                if mode not in ('shared', 'exclusive'):
                    raise ScheduleError('Queue mode must be shared or exclusive')
                if mode != row['mode'] and db.execute('SELECT 1 FROM reservation WHERE queue=?', (id,)).fetchone():
                    raise ScheduleError('Cancel the queue reservations before changing mode')
                paused = row['paused'] if action == 'update' else action == 'pause'
                db.execute('UPDATE queue SET mode=?,paused=? WHERE id=?', (mode, paused, id))
            if action in ('move', 'remove', 'split', 'merge'):
                sources = options.get('sources', [])
                batches = options.get('batches', [])
                comparisons = options.get('comparisons', [])
                dest = None if action == 'remove' else id
                if action == 'merge':
                    if not sources or id in sources:
                        raise ScheduleError('Select source queues distinct from the target')
                    for source in sources:
                        one(db, 'SELECT * FROM queue WHERE id=?', (source,), 'source queue')
                        if db.execute('SELECT 1 FROM reservation WHERE queue=?', (source,)).fetchone():
                            raise ScheduleError('Cancel source queue reservations before merging')
                        db.execute('UPDATE batch SET queue=? WHERE queue=?', (id, source))
                        db.execute('UPDATE routing SET queue=? WHERE queue=?', (id, source))
                        db.execute('DELETE FROM queue WHERE id=?', (source,))
                else:
                    if not batches and not comparisons:
                        raise ScheduleError('Select at least one batch or comparison')
                    for batch in batches:
                        self.batch_open(db, batch)
                        if db.execute('SELECT 1 FROM reservation WHERE batch=?', (batch,)).fetchone():
                            raise ScheduleError('Cancel the batch reservations before rerouting')
                        if action != 'remove':
                            db.execute('UPDATE batch SET queue=? WHERE id=?', (dest, batch))
                        else:
                            db.execute('UPDATE batch SET queue=NULL WHERE id=? AND queue=?', (batch, id))
                    for item in comparisons:
                        batch, comparison = name(item['batch']), name(item['comparison'])
                        self.batch_open(db, batch)
                        if db.execute('SELECT 1 FROM reservation WHERE batch=? AND comparison=?',
                                      (batch, comparison)).fetchone():
                            raise ScheduleError('Cancel the comparison reservation before rerouting')
                        path = self.root / 'batches' / (batch + '.sqlite3')
                        with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as ledger:
                            one(ledger, 'SELECT 1 FROM comparison WHERE id=?', (comparison,), 'comparison')
                        if db.execute('SELECT 1 FROM occupancy WHERE batch=? AND comparison=?',
                                      (batch, comparison)).fetchone():
                            raise ScheduleError('A leased comparison already has its queue')
                        if dest:
                            db.execute('INSERT OR REPLACE INTO routing VALUES (?,?,?)', (batch, comparison, dest))
                        else:
                            db.execute('DELETE FROM routing WHERE batch=? AND comparison=? AND queue=?',
                                       (batch, comparison, id))
            if action not in ('get','create','update','pause','resume','move','remove','split','merge'):
                raise ScheduleError('Unknown queue action')
            return {**dict(one(db, 'SELECT * FROM queue WHERE id=?', (id,), 'queue')),
                    'batches': [r[0] for r in db.execute('SELECT id FROM batch WHERE queue=?', (id,))],
                    'comparisons': [dict(r) for r in db.execute(
                        'SELECT batch,comparison FROM routing WHERE queue=?', (id,))],
                    'reservations': [dict(r) for r in db.execute('SELECT * FROM reservation WHERE queue=?', (id,))]}

    def prepare(self, batch, identifier, job):
        name(identifier)
        payload = encode(recipe(job))
        with self.transaction(batch) as db:
            self.batch_open(db, batch)
            old = db.execute('SELECT recipe FROM ledger.comparison WHERE id=?', (identifier,)).fetchone()
            if old and old[0] != payload:
                raise ScheduleError('Comparison is frozen. Prepare a different identifier for a changed recipe')
            for item in job.get('inputs', []):
                if 'lease' in item:
                    if db.execute('SELECT 1 FROM reclaiming WHERE lease=?', (item['lease'],)).fetchone():
                        raise ScheduleError('Input lease is being reclaimed or has been released')
                    db.execute('INSERT OR IGNORE INTO artifact_ref VALUES (?,?,?)',
                               (item['lease'], batch, identifier))
            db.execute('INSERT OR IGNORE INTO ledger.comparison VALUES (?,?)', (identifier, payload))
        return {'comparison': identifier}

    def assign(self, batch, role, session, comparison=None, lease=None, version=None):
        if role not in ('execute', 'analysis'):
            raise ScheduleError('Use execute or analysis assignment')
        name(session)
        subject = name(comparison if role == 'execute' else lease)
        with self.transaction(batch) as db:
            self.batch_open(db, batch)
            registered = db.execute('SELECT batch FROM session_batch WHERE session=?', (session,)).fetchone()
            if registered and registered['batch'] != batch:
                raise ScheduleError('Use a separate session for another batch')
            db.execute('INSERT OR IGNORE INTO session_batch VALUES (?,?)', (session, batch))
            if role == 'execute':
                one(db, 'SELECT 1 FROM ledger.comparison WHERE id=?', (subject,), 'comparison')
            else:
                attempt = one(db, 'SELECT phase,request FROM ledger.attempt WHERE lease=?', (subject,), 'lease')
                if attempt['phase'] not in TERMINAL:
                    raise ScheduleError('Analysis requires a terminal attempt')
                if session in json.loads(attempt['request'])['executors']:
                    raise ScheduleError('Use an independent analysis session')
            old = db.execute('SELECT * FROM ledger.assignment WHERE role=? AND subject=?', (role, subject)).fetchone()
            active = db.execute('SELECT * FROM ledger.session_focus WHERE session=?', (session,)).fetchone()
            if active and (active['role'], active['subject']) != (role, subject):
                if active['role'] != role or (role == 'execute' and db.execute(
                        '''SELECT 1 FROM ledger.attempt WHERE comparison=? AND phase IN ('leased','running','unknown')''',
                        (active['subject'],)).fetchone()) or (role == 'analysis' and db.execute(
                        'SELECT 1 FROM ledger.attempt WHERE lease=? AND verdict IS NULL',
                        (active['subject'],)).fetchone()):
                    raise ScheduleError('Session already holds a live or different-role assignment')
            if old and old['session'] == session and active and (active['role'], active['subject']) == (role, subject):
                return dict(old)
            if old and old['version'] != version:
                raise ScheduleError('Assignment changed. Use the current version for handover')
            updated = old['version'] + 1 if old else 1
            if old:
                db.execute('DELETE FROM ledger.session_focus WHERE session=? AND role=? AND subject=?',
                           (old['session'], role, subject))
            db.execute('''INSERT INTO ledger.assignment VALUES (?,?,?,?) ON CONFLICT(role,subject)
                          DO UPDATE SET session=excluded.session,version=excluded.version''',
                       (role, subject, session, updated))
            db.execute('INSERT OR REPLACE INTO ledger.session_focus VALUES (?,?,?)', (session, role, subject))
        return {'role': role, 'subject': subject, 'session': session, 'version': updated}

    @staticmethod
    def require_assignment(db, role, subject, session, version):
        row = one(db, 'SELECT * FROM ledger.assignment WHERE role=? AND subject=?',
                  (role, subject), 'assignment')
        if (row['session'], row['version']) != (session, version) or not db.execute(
                'SELECT 1 FROM ledger.session_focus WHERE session=? AND role=? AND subject=?',
                (session, role, subject)).fetchone():
            raise ScheduleError('Assignment session or version changed')

    def context(self, batch, session):
        if batch is None:
            with self.transaction() as control:
                batch = one(control, 'SELECT batch FROM session_batch WHERE session=?', (session,), 'session')[0]
        with self.transaction(batch) as db:
            item = dict(one(db, '''SELECT a.* FROM ledger.assignment a JOIN ledger.session_focus f
                                   USING(role,subject,session) WHERE f.session=?''', (session,), 'session'))
            query = ('SELECT * FROM ledger.attempt WHERE comparison=? ORDER BY number DESC LIMIT 1'
                     if item['role'] == 'execute' else 'SELECT * FROM ledger.attempt WHERE lease=?')
            attempt = db.execute(query, (item['subject'],)).fetchone()
            return {**item, 'batch': batch, 'attempt': self.attempt_view(attempt) if attempt else None}

    @staticmethod
    def route_queue(db, batch, identifier):
        row = db.execute('SELECT queue FROM routing WHERE batch=? AND comparison=?', (batch, identifier)).fetchone()
        queue = row[0] if row else Scheduler.batch_open(db, batch)['queue']
        row = one(db, 'SELECT * FROM queue WHERE id=?', (queue,), 'comparison queue')
        if row['paused']:
            raise ScheduleError('Queue is paused')
        return row

    def reserve(self, batch, node, identifier, cancel=False):
        with self.transaction(batch) as db:
            if cancel:
                return {'cancelled': bool(db.execute('DELETE FROM reservation WHERE node=? AND batch=? AND comparison=?',
                                                      (node, batch, identifier)).rowcount)}
            self.batch_open(db, batch)
            one(db, 'SELECT 1 FROM ledger.comparison WHERE id=?', (identifier,), 'comparison')
            one(db, "SELECT 1 FROM node WHERE id=? AND state='active'", (node,), 'active node')
            queue = self.route_queue(db, batch, identifier)
            if queue['mode'] != 'exclusive':
                raise ScheduleError('Only exclusive work can reserve a drain')
            old = db.execute('SELECT * FROM reservation WHERE node=?', (node,)).fetchone()
            if old and (old['batch'], old['comparison']) != (batch, identifier):
                raise ScheduleError('Node is already reserved')
            db.execute('INSERT OR IGNORE INTO reservation VALUES (?,?,?,?)', (node, batch, identifier, queue['id']))
            return {'node': node, 'batch': batch, 'comparison': identifier, 'queue': queue['id']}

    def claim(self, batch, identifier, session, version, peak_mib, observations, retry=None):
        integer(peak_mib, 'peak_mib')
        errors = {}
        with self.transaction(batch) as db:
            self.batch_open(db, batch)
            self.require_assignment(db, 'execute', identifier, session, version)
            queue = self.route_queue(db, batch, identifier)
            job = json.loads(one(db, 'SELECT recipe FROM ledger.comparison WHERE id=?',
                                 (identifier,), 'comparison')[0])
            if any('lease' in item and db.execute('SELECT 1 FROM reclaiming WHERE lease=?',
                                                  (item['lease'],)).fetchone() for item in job.get('inputs', [])):
                raise ScheduleError('Input lease is being reclaimed or has been released')
            old = None
            if retry:
                old = one(db, 'SELECT * FROM ledger.attempt WHERE lease=? AND comparison=?',
                          (retry, identifier), 'retry lease')
                if old['phase'] != 'failed' or old['verdict'] or old['package'] or not old['result']:
                    raise ScheduleError('Only an unsettled failed step can use the same lease')
                original = json.loads(old['request'])
                if queue['mode'] != original['mode']:
                    raise ScheduleError('Retry needs the original isolation mode')
            for facts in observations:
                host = facts['node']
                try:
                    self.admit(db, host, batch, identifier, queue, job, peak_mib, facts, old)
                except ScheduleError as error:
                    errors[host] = str(error)
                    continue
                node_info = one(db, 'SELECT config FROM node WHERE id=?', (host,), 'node')
                config = json.loads(node_info['config'])
                lease = retry or uuid4().hex
                number = old['number'] if old else db.execute(
                    'SELECT coalesce(max(number),0)+1 FROM ledger.attempt WHERE comparison=?', (identifier,)).fetchone()[0]
                request = {'lease': lease, 'batch': batch, 'comparison': identifier, 'node': host,
                           'mode': queue['mode'], 'gpu_uuid': facts['gpu_uuid'], 'peak_mib': peak_mib,
                           'job': job, 'node_config': config, 'executors': [session], 'queue': queue['id'],
                           'retry_seq': old['seq'] if old else None}
                if old:
                    request['node_config'] = original['node_config']
                    request['queue'] = original['queue']
                    request['executors'] = list(dict.fromkeys([*original['executors'], session]))
                    db.execute("UPDATE ledger.attempt SET phase='leased',request=? WHERE lease=?",
                               (encode(request), lease))
                else:
                    db.execute('''INSERT INTO ledger.attempt(lease,comparison,number,node,queue,phase,request)
                                  VALUES (?,?,?,?,?,'leased',?)''',
                               (lease, identifier, number, host, queue['id'], encode(request)))
                db.execute('INSERT INTO occupancy VALUES (?,?,?,?,?,?,?,?)',
                           (lease, host, batch, identifier, queue['mode'], peak_mib, facts['gpu_uuid'],
                            job.get('output_bytes', 0)))
                if job.get('artifacts'):
                    package = job['package_bytes']
                    db.execute('INSERT INTO pending_storage VALUES (?,?,?,?,?)',
                               (lease, host, batch, package, package))
                db.execute('DELETE FROM reservation WHERE node=? AND batch=? AND comparison=?',
                           (host, batch, identifier))
                for item in job.get('inputs', []):
                    if 'lease' in item:
                        db.execute('INSERT OR IGNORE INTO artifact_ref VALUES (?,?,?)',
                                   (item['lease'], batch, identifier))
                return {key: request[key] for key in ('lease', 'node', 'gpu_uuid', 'queue', 'mode', 'peak_mib')}
        raise ScheduleError(encode({'comparison': identifier, 'failures': errors}))

    @staticmethod
    def admit(db, host, batch, identifier, queue, job, peak, facts, old):
        row = one(db, 'SELECT * FROM node WHERE id=?', (host,), 'node')
        if row['state'] != 'active' or row['power']:
            raise ScheduleError('Node is draining, retired or in a power transition')
        if facts.get('revision') != row['revision']:
            raise ScheduleError(facts.get('error', 'Node configuration changed during probe'))
        if facts.get('error'):
            raise ScheduleError(facts['error'])
        if not facts.get('gpu_uuid') or type(facts.get('free_mib')) is not int:
            raise ScheduleError('Node needs one measurable GPU')
        config = json.loads(row['config'])
        if not {'max_runs', 'vram_mib'} <= config.keys():
            raise ScheduleError('Set max_runs and vram_mib before claiming')
        if job.get('artifacts') and not all(config.get(key) for key in (
                'outbox', 'transfer_config', 'transfer_instance', 'transfer_state')):
            raise ScheduleError('Run artifacts require an explicitly configured Transfer source')
        if old and (old['node'] != host or json.loads(old['request'])['gpu_uuid'] != facts['gpu_uuid']):
            raise ScheduleError('Retry needs the original node and GPU')
        reserved = db.execute('SELECT * FROM reservation WHERE node=?', (host,)).fetchone()
        if reserved and (reserved['batch'], reserved['comparison']) != (batch, identifier):
            raise ScheduleError('Node is reserved for exclusive work')
        other = list(db.execute('SELECT * FROM occupancy WHERE node=? OR gpu=?', (host, facts['gpu_uuid'])))
        if db.execute('SELECT 1 FROM occupancy WHERE batch=? AND comparison=?', (batch, identifier)).fetchone():
            raise ScheduleError('Comparison has an active lease')
        if any(r['gpu'] != facts['gpu_uuid'] or r['node'] != host for r in other):
            raise ScheduleError('GPU changed or is registered through another alias with outstanding leases')
        if queue['mode'] == 'exclusive' and (other or facts.get('compute_pids') != []):
            raise ScheduleError('Exclusive run needs a drained GPU')
        if any(r['mode'] == 'exclusive' for r in other) or len(other) >= config['max_runs']:
            raise ScheduleError('No compatible run slots')
        if peak > facts['free_mib'] or sum(r['peak'] for r in other) + peak > min(
                config['vram_mib'], facts['total_mib']):
            raise ScheduleError('Insufficient VRAM budget or measured free VRAM')
        outstanding = list(db.execute('SELECT * FROM pending_storage WHERE node=?', (host,)))
        package = job.get('package_bytes', 0)
        required_disk = (sum(r['disk'] for r in other) + job.get('output_bytes', 0) + package
                         + sum(r['seal_bytes'] for r in outstanding)
                         + max([package, *(r['readback_bytes'] for r in outstanding)]))
        if required_disk > facts.get('free_bytes', 0):
            raise ScheduleError(f'Insufficient source storage: need {required_disk} bytes')

    @staticmethod
    def attempt_view(row):
        result = dict(row)
        for key in ('request', 'result', 'package', 'receipt'):
            result[key] = json.loads(result[key]) if result[key] else None
        return result

    def attempt(self, batch, lease):
        with self.transaction(batch) as db:
            return self.attempt_view(one(db, 'SELECT * FROM ledger.attempt WHERE lease=?', (lease,), 'lease'))

    def authorize_execution(self, batch, lease, session, version, record_start=False):
        with self.transaction(batch) as db:
            row = one(db, 'SELECT comparison,phase,request FROM ledger.attempt WHERE lease=?', (lease,), 'lease')
            self.require_assignment(db, 'execute', row['comparison'], session, version)
            if record_start and row['phase'] in ACTIVE:
                request = json.loads(row['request'])
                if session not in request['executors']:
                    request['executors'].append(session)
                    db.execute('UPDATE ledger.attempt SET request=? WHERE lease=?', (encode(request), lease))

    def observe(self, batch, lease, remote):
        with self.transaction(batch) as db:
            row = one(db, 'SELECT * FROM ledger.attempt WHERE lease=?', (lease,), 'lease')
            phase, seq, result = row['phase'], row['seq'], row['result']
            for event in remote.get('events', []):
                if event['lease'] != lease:
                    raise ScheduleError('Event belongs to a different lease')
                if event['seq'] <= seq:
                    continue
                if event['seq'] != seq + 1:
                    raise ScheduleError('Gap in the event cursor')
                seq = event['seq']
                if event['kind'] == 'started':
                    phase = 'running'
                elif event['kind'] in TERMINAL:
                    phase, result = event['kind'], encode(event)
            if phase in ACTIVE and remote['status'] == 'unknown':
                phase = 'unknown'
            db.execute('UPDATE ledger.attempt SET phase=?,seq=?,result=? WHERE lease=?',
                       (phase, seq, result, lease))
            if phase in TERMINAL and row['phase'] in ACTIVE:
                db.execute('DELETE FROM occupancy WHERE lease=?', (lease,))
                if phase != 'finished':
                    db.execute('DELETE FROM pending_storage WHERE lease=?', (lease,))
            return self.attempt_view(one(db, 'SELECT * FROM ledger.attempt WHERE lease=?', (lease,), 'lease'))

    def settle(self, batch, lease, session, version, verdict, evidence):
        if verdict not in ('valid', 'failed', 'invalid') or not isinstance(evidence, str) or not evidence.strip():
            raise ScheduleError('Supply a verdict and evidence reference')
        with self.transaction(batch) as db:
            row = one(db, 'SELECT * FROM ledger.attempt WHERE lease=?', (lease,), 'lease')
            self.require_assignment(db, 'analysis', lease, session, version)
            if row['phase'] not in TERMINAL or (verdict == 'valid' and row['phase'] != 'finished'):
                raise ScheduleError('Attempt has no matching terminal result')
            if row['verdict'] and (row['verdict'], row['evidence']) != (verdict, evidence):
                raise ScheduleError('Attempt is already settled')
            db.execute('UPDATE ledger.attempt SET verdict=?,evidence=? WHERE lease=?', (verdict, evidence, lease))
            if not db.execute('SELECT 1 FROM occupancy WHERE batch=? AND comparison=?',
                              (batch, row['comparison'])).fetchone():
                db.execute('DELETE FROM artifact_ref WHERE batch=? AND comparison=?', (batch, row['comparison']))
        return {'lease': lease, 'verdict': verdict, 'evidence': evidence}

    def archive_state(self, batch, lease, package=None, receipt=None, reclaim=False, released=False):
        with self.transaction(batch) as db:
            row = one(db, 'SELECT * FROM ledger.attempt WHERE lease=?', (lease,), 'lease')
            if row['phase'] != 'finished':
                raise ScheduleError('Archival requires a finished attempt')
            if package:
                if row['package'] and json.loads(row['package']) != package:
                    raise ScheduleError('Sealed package has changed')
                db.execute('UPDATE ledger.attempt SET package=? WHERE lease=?', (encode(package), lease))
                db.execute('UPDATE pending_storage SET seal_bytes=0,readback_bytes=? WHERE lease=?',
                           (package['size'], lease))
            if receipt:
                if not row['package']:
                    raise ScheduleError('Receipt needs a sealed package')
                if row['receipt'] and json.loads(row['receipt']) != receipt:
                    raise ScheduleError('Receipt has changed')
                db.execute('UPDATE ledger.attempt SET receipt=? WHERE lease=?', (encode(receipt), lease))
                if json.loads(row['request'])['job'].get('retain_source') or row['released']:
                    db.execute('DELETE FROM pending_storage WHERE lease=?', (lease,))
                else:
                    db.execute('UPDATE pending_storage SET readback_bytes=0 WHERE lease=?', (lease,))
            if reclaim:
                if not row['verdict'] or not row['receipt'] or db.execute(
                        'SELECT 1 FROM artifact_ref WHERE lease=?', (lease,)).fetchone():
                    raise ScheduleError('Reclamation requires settlement, a receipt and no active references')
                db.execute('INSERT OR IGNORE INTO reclaiming VALUES (?)', (lease,))
            if released:
                one(db, 'SELECT 1 FROM reclaiming WHERE lease=?', (lease,), 'reclamation')
                db.execute('UPDATE ledger.attempt SET released=1 WHERE lease=?', (lease,))
                db.execute('DELETE FROM pending_storage WHERE lease=?', (lease,))
        return self.attempt(batch, lease)

    def status(self, batch=None):
        with self.transaction(batch) as db:
            result = {'batches': [dict(r) for r in db.execute('SELECT * FROM batch ORDER BY id')],
                      'leases': [dict(r) for r in db.execute('SELECT * FROM occupancy ORDER BY node,lease')],
                      'reservations': [dict(r) for r in db.execute('SELECT * FROM reservation ORDER BY node')]}
            if batch:
                result['comparisons'] = [r[0] for r in db.execute('SELECT id FROM ledger.comparison ORDER BY id')]
                result['attempts'] = [self.attempt_view(r) for r in db.execute(
                    'SELECT * FROM ledger.attempt ORDER BY comparison,number')]
        return result

    def close(self, batch):
        with self.transaction(batch) as db:
            if db.execute('SELECT 1 FROM ledger.attempt WHERE verdict IS NULL').fetchone() or any(
                    db.execute(f'SELECT 1 FROM {table} WHERE batch=?', (batch,)).fetchone()
                    for table in ('occupancy', 'reservation', 'pending_storage')):
                raise ScheduleError('Batch still has runs, reservations or unprocessed archives')
            db.execute('DELETE FROM artifact_ref WHERE batch=?', (batch,))
            db.execute('DELETE FROM routing WHERE batch=?', (batch,))
            db.execute('UPDATE batch SET closed=1,queue=NULL WHERE id=?', (batch,))
        return {'closed': batch}
