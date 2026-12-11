"""Project-independent Harness CLI. Read configuration on every invocation."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys
import time

import archive
from remote import Route, RemoteError
from scheduler import ACTIVE, Scheduler, ScheduleError, encode, name


class RunnerError(RuntimeError):
    pass


def execute(host, config, argv, timeout):
    command = shlex.join(argv)
    if config.get('route'):
        with Route(config['route']) as route:
            result = route.execute(command, timeout)
        return '\n'.join(part.get('text', '') for part in result.get('content', []))
    try:
        result = subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=8', name(host), command],
                                capture_output=True, encoding='utf-8', errors='replace', timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise RemoteError(f'{host}: SSH request failed ({type(error).__name__})') from error
    if result.returncode:
        raise RemoteError(f'{host}: SSH exited with status {result.returncode}')
    return result.stdout


def rpc(host, config, action, payload, timeout=45):
    output = execute(host, config, [config['python'], '-B', config['runner'], '--root', config['runtime'],
                                    action, encode(payload)], timeout)
    for line in output.splitlines():
        if line.startswith('SCI_RUNNER '):
            result = json.loads(line.partition(' ')[2])
            if 'error' in result:
                raise RunnerError(result['error'])
            return result
    raise RemoteError(f'{host}: missing runner response')


def probe(scheduler, candidates=None):
    nodes = scheduler.nodes()

    def inspect(host):
        if host not in nodes:
            return {'node': host, 'error': 'Unknown node'}
        row = nodes[host]
        meta = {'node': host, 'revision': row['revision'], 'configuration': row['config'], 'state': row['state']}
        try:
            return {**meta, 'reachable': True, **rpc(
                host, row['config'], 'probe', {'outbox': row['config'].get('outbox')}, timeout=25)}
        except (ValueError, RuntimeError, OSError) as error:
            return {**meta, 'reachable': False, 'error': str(error),
                    'sampled_at': datetime.now(timezone.utc).isoformat()}

    selection = list(nodes if candidates is None else dict.fromkeys(candidates))
    if not selection:
        return []
    with ThreadPoolExecutor(max_workers=min(32, len(selection))) as pool:
        observations = list(pool.map(inspect, selection))
    status = scheduler.status()
    for facts in observations:
        host = facts['node']
        facts['leases'] = [r for r in status['leases'] if r['node'] == host]
        facts['reservation'] = next((r for r in status['reservations'] if r['node'] == host), None)
    return observations


def remote(scheduler, batch, action, lease, seconds=30, session=None, version=None, *, with_status=False):
    row = scheduler.attempt(batch, lease)
    spec = row['request']
    if action in ('start', 'cancel'):
        scheduler.authorize_execution(batch, lease, session, version, record_start=action == 'start')
    if action in ('start', 'cancel') and row['phase'] not in ACTIVE:
        if action == 'start' or row['phase'] == 'cancelled':
            return (row, row['phase']) if with_status else row
        raise ScheduleError('Only a live, never-started lease can be cancelled')
    request = {'lease': lease, 'after': row['seq']}
    if action == 'start':
        request.update({key: spec[key] for key in ('batch', 'comparison', 'node', 'mode', 'gpu_uuid',
                                                  'peak_mib', 'job', 'retry_seq')})
    elif action == 'cancel':
        request['retry_seq'] = spec['retry_seq']
    if action == 'watch':
        request['seconds'] = seconds
    try:
        result = rpc(row['node'], spec['node_config'], 'wait' if action == 'watch' else action, request,
                     max(45, seconds + 15))
    except RemoteError:
        scheduler.observe(batch, lease, {'status': 'unknown'}, after=row['seq'])
        raise
    updated = scheduler.observe(batch, lease, result, after=row['seq'])
    return (updated, result['status']) if with_status else updated


def archive_run(scheduler, batch, action, lease, seconds=0):
    row = scheduler.attempt(batch, lease)
    config = {'id': row['node'], **row['request']['node_config']}
    if not all(config.get(key) for key in ('outbox', 'transfer_config', 'transfer_instance', 'transfer_state')):
        raise ScheduleError('Configure the outbox and Transfer source before claiming an archival run')
    if action == 'submit-archive':
        package = row['package']
        if package is None:
            remote_package = rpc(row['node'], config, 'seal', {'lease': lease, 'outbox': config['outbox']}, 300)
            package = archive.package_facts(remote_package, config)
            scheduler.archive_state(batch, lease, package=package)
        archive.submit(config, package)
        return package
    if not row['package']:
        raise ScheduleError('Submit the archive first')
    if action == 'release':
        if row['released']:
            return row
        receipt = archive.inspect(config, row['package']).get('receipt')
        if not receipt or receipt != row['receipt']:
            raise ScheduleError('A recorded verified receipt is required')
        scheduler.archive_state(batch, lease, reclaim=True)
        result = rpc(row['node'], config, 'release', {'lease': lease, 'receipt': receipt,
                                                     'transfer_state': config['transfer_state']}, 240)
        if result != {'lease': lease, 'package': receipt['id'], 'released': True}:
            raise ScheduleError('Source did not confirm the reclamation')
        return scheduler.archive_state(batch, lease, released=True)
    _, queue = archive.transfer_config(config)
    deadline = time.monotonic() + seconds
    with archive.queue_change(queue.parent) if seconds else nullcontext(lambda _: False) as change:
        while True:
            result = archive.inspect(config, row['package'])
            if result.get('receipt'):
                scheduler.archive_state(batch, lease, receipt=result['receipt'])
                return result
            left = deadline - time.monotonic()
            if result.get('error') or left <= 0 or not change(left):
                return result


def power(scheduler, node, target, folder=None, retry=False, seconds=10):
    if target not in ('cpu', 'off'):
        raise ScheduleError('Use cpu or off')
    with scheduler.transaction() as db:
        row = db.execute('SELECT * FROM node WHERE id=?', (name(node),)).fetchone()
        if not row or row['state'] == 'retired':
            raise ScheduleError('Select a registered, non-retired node')
        config = {'id': node, **json.loads(row['config'])}
        if not config.get('console_instance') or not config.get('transfer_config'):
            raise ScheduleError('Configure the AutoDL instance and Transfer source first')
        previous = json.loads(row['power']) if row['power'] else None
        if previous and previous['target'] == target:
            intent = previous
        else:
            if previous and previous['stage'] != 'complete':
                raise ScheduleError('Finish the previous power intent')
            intent = {'target': target, 'stage': 'draining', 'folder': name(folder)}
            db.execute("UPDATE node SET state='draining',power=? WHERE id=?", (encode(intent), node))
        if intent['stage'] == 'complete' or scheduler.node_busy(db, node, include_storage=target == 'off'):
            return intent
    if intent['stage'] == 'draining':
        facts = rpc(node, config, 'probe', {})
        if facts.get('gpu_error') or (facts['gpu_count'] != 0 and facts.get('compute_pids') != []):
            raise ScheduleError('Wait for the node GPU to drain before stopping it')
        if target == 'off':
            settings, path = archive.transfer_config(config)
            from snapshot import legacy_storage
            if pending := legacy_storage(scheduler, node):
                raise ScheduleError(f'Imported legacy batches still reference this host: {pending}')
            with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
                if db.execute("SELECT 1 FROM jobs WHERE stage<>'done'").fetchone():
                    raise ScheduleError('Transfer source has unfinished local packages')
            archive.transfer_modules()
            from worker import run_cloud
            if any(job['stage'] != 'received' for job in run_cloud(settings, 'status')):
                raise ScheduleError('Transfer source has unacknowledged packages')
        intent['stage'] = 'checked'
        record_power(scheduler, node, intent)
    if intent['stage'] == 'checked':
        action = 'drain-off' if target == 'cpu' else 'final-off'
        if not archive.panel_request(config, intent['folder'], action, timeout=seconds, retry=retry):
            return intent
        intent['stage'] = 'stopped' if target == 'cpu' else 'complete'
        record_power(scheduler, node, intent)
    if intent['stage'] == 'stopped':
        if not archive.panel_request(config, intent['folder'], 'cpu', timeout=seconds, retry=retry):
            return intent
        if rpc(node, config, 'probe', {})['gpu_count'] != 0:
            raise ScheduleError('Waiting for the instance to return in CPU mode')
        intent['stage'] = 'complete'
        record_power(scheduler, node, intent)
    return intent


def record_power(scheduler, node, intent):
    with scheduler.transaction() as db:
        row = db.execute('SELECT power FROM node WHERE id=?', (node,)).fetchone()
        old = json.loads(row['power']) if row and row['power'] else {}
        if (old.get('target'), old.get('folder')) != (intent['target'], intent['folder']):
            raise ScheduleError('Node power intent changed')
        stages = ('draining', 'checked', 'stopped', 'complete')
        if stages.index(intent['stage']) > stages.index(old['stage']):
            db.execute('UPDATE node SET power=? WHERE id=?', (encode(intent), node))


def dispatch(scheduler, batch, operation, payload):
    if operation == 'init':
        return scheduler.init()
    if operation in ('export', 'import', 'legacy'):
        from snapshot import dispatch_snapshot
        return dispatch_snapshot(scheduler, batch, operation, payload)
    if operation == 'controller':
        from controller import dispatch_controller
        return dispatch_controller(scheduler, batch, payload)
    if operation in ('node', 'queue'):
        if operation == 'node' and payload.get('action') == 'retire':
            from snapshot import legacy_storage
            if pending := legacy_storage(scheduler, payload['id']):
                raise ScheduleError(f'Imported legacy batches still reference this host: {pending}')
        return getattr(scheduler, operation)(**payload)
    if operation == 'probe':
        return probe(scheduler, payload.get('candidates'))
    if operation == 'power':
        return power(scheduler, **payload)
    if operation == 'status':
        return scheduler.status(batch)
    if operation == 'context':
        return scheduler.context(batch, payload['session'])
    if batch is None:
        raise ScheduleError('Specify --batch for this operation')
    if operation == 'claim':
        args = dict(payload)
        if 'dispatch_id' in args:
            raise ScheduleError('Use controller run for queued comparisons')
        node = args.pop('node', None)
        candidates = args.pop('candidates', None)
        if bool(node) == bool(candidates):
            raise ScheduleError('Specify a host or an ordered list of candidate hosts')
        if candidates and (not isinstance(candidates, list) or any(not isinstance(host, str) for host in candidates)):
            raise ScheduleError('Candidates must be an ordered list of host aliases')
        return scheduler.claim(batch, observations=probe(scheduler, [node] if node else candidates), **args)
    if operation in ('start', 'watch', 'reconcile', 'cancel'):
        return remote(scheduler, batch, operation, **payload)
    if operation in ('submit-archive', 'archive-wait', 'release'):
        return archive_run(scheduler, batch, operation, **payload)
    if operation == 'close':
        from snapshot import legacy_close_check
        legacy_close_check(scheduler, batch)
    return getattr(scheduler, operation.replace('-', '_'))(batch, **payload)


COMMANDS = ('init', 'node', 'queue', 'probe', 'power', 'open', 'catalog-state', 'publish-input', 'controller',
            'prepare', 'assign', 'context', 'reserve', 'coverage',
            'claim', 'start', 'watch', 'reconcile', 'cancel', 'settle', 'submit-archive', 'archive-wait',
            'release', 'close', 'status', 'export', 'import', 'legacy')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=COMMANDS)
    parser.add_argument('--workspace', type=Path, default=os.environ.get('SCIORCHESTRATOR_WORKSPACE'))
    parser.add_argument('--batch')
    parser.add_argument('--input', type=Path)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    if args.workspace is None:
        parser.error('Provide --workspace or SCIORCHESTRATOR_WORKSPACE')
    try:
        if args.input is None:
            payload = {}
        else:
            raw = sys.stdin.buffer.read() if str(args.input) == '-' else args.input.read_bytes()
            payload = json.loads(raw.decode('utf-8-sig'))
        if args.dry_run:
            if args.operation != 'import':
                parser.error('--dry-run applies to import')
            payload['dry_run'] = True
        result = dispatch(Scheduler(args.workspace), args.batch, args.operation, payload)
        print(json.dumps(result, ensure_ascii=True, indent=2))
    except (ValueError, RuntimeError, OSError, KeyError, TypeError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        print(encode({'error': str(error)}), file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
