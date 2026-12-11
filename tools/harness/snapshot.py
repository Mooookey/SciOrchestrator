"""Versioned controller snapshots and a bounded adapter for imported attempts."""

import base64
from contextlib import closing, nullcontext
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from zipfile import ZipFile, ZIP_DEFLATED
import zlib

from scheduler import Scheduler, ScheduleError, encode, name, relative


VERSION = 1
LEGACY_OPERATIONS = ('status', 'group-status', 'index', 'context', 'assign', 'handoff', 'settle',
                     'watch', 'reconcile', 'submit-archive', 'archive-wait', 'release')


def digest_file(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def db_copy(source, output):
    with closing(sqlite3.connect(source.resolve().as_uri() + '?mode=ro', uri=True)) as db, closing(
            sqlite3.connect(output)) as copied:
        db.backup(copied)
        check = copied.execute('PRAGMA integrity_check').fetchone()[0]
        if check != 'ok':
            raise ScheduleError(f'SQLite integrity check failed: {source.name}')


def collect(directory, prefix):
    return {f'{prefix}/{file.relative_to(directory).as_posix()}': file
            for file in directory.rglob('*') if file.is_file() and not file.is_symlink()
            and not file.name.endswith(('-wal', '-shm', '-journal', '.lock', '.local.json'))}


def legacy_inventory(source):
    files = {}
    batches = {}
    references = {}
    transfer = {}
    for path in sorted(source.iterdir()):
        if path.is_file() and not path.name.endswith(('-wal', '-shm', '-journal')):
            files['legacy/experiments/' + path.name] = path
        if not re.fullmatch(r'\d{8}-\d{6}', path.name) or not (path / 'state.sqlite3').is_file():
            continue
        files.update(collect(path, 'legacy/experiments/' + path.name))
        with closing(sqlite3.connect((path / 'state.sqlite3').as_uri() + '?mode=ro', uri=True)) as db:
            meta = dict(db.execute("SELECT key,value FROM meta WHERE key IN ('closed','binding')"))
            binding = json.loads(meta['binding'])
            summary = dict(db.execute('SELECT phase,count(*) FROM attempt GROUP BY phase'))
            unsettled = db.execute('SELECT count(*) FROM attempt WHERE verdict IS NULL').fetchone()[0]
        batches[path.name] = {'closed': json.loads(meta['closed']), 'attempts': summary, 'unsettled': unsettled}
        for key in ('plan', 'plan_ref', 'science_plan_ref', 'config', 'matrix'):
            if key not in binding:
                continue
            ref = (path / binding[key]).resolve()
            if not ref.is_file():
                references[str(ref)] = None
                continue
            if path in ref.parents:
                continue
            token = hashlib.sha256(str(ref.parent).encode()).hexdigest()[:20]
            prefix = f'legacy/references/{token}'
            references[str(ref)] = prefix + '/' + ref.name
            if key in ('plan_ref', 'science_plan_ref'):
                files.update(collect(ref.parent, prefix))
            else:
                files[references[str(ref)]] = ref
        for node in binding['nodes']:
            if not node.get('transfer_config'):
                continue
            config = Path(node['transfer_config'])
            token = hashlib.sha256(str(config).encode()).hexdigest()[:20]
            queue = config.parent / 'runtime' / 'queue.sqlite3'
            transfer[token] = {'configuration_reference': str(config), 'host': node['id'],
                               'source': node.get('transfer_state'), 'local_queue': queue.is_file()}
            if queue.is_file():
                files[f'legacy/transfer/{token}/queue.sqlite3'] = queue
    if not batches:
        raise ScheduleError('No legacy batch databases found')
    return files, {'source': str(source), 'batches': batches, 'references': references, 'transfer': transfer}


def hosts_from(source):
    path = source / 'gpu-pool.sqlite3'
    if not path.is_file():
        return {}
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
        return {host: {'state': state, 'config': json.loads(config)}
                for host, config, state in db.execute('SELECT id,config,state FROM pool_node')}


def legacy_power(source):
    path = source / 'gpu-pool.sqlite3'
    if not path.is_file():
        return None
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
        row = db.execute("SELECT value FROM pool_state WHERE key='power'").fetchone()
        return json.loads(row[0]) if row else None


def cloud_queue(host, config, source, target):
    from orchestrator import execute
    script = """import base64, pathlib, sqlite3, sys, tempfile, zlib
p = (pathlib.Path(sys.argv[1]) if sys.argv[1] else pathlib.Path.home()/'.local/state/research-transfer')/'queue.sqlite3'
if not p.is_file():
    print('SCI_SNAPSHOT absent')
else:
    with tempfile.TemporaryDirectory() as d:
        q = pathlib.Path(d)/'queue.sqlite3'
        a = sqlite3.connect(p.as_uri()+'?mode=ro', uri=True)
        b = sqlite3.connect(q)
        a.backup(b)
        b.close()
        a.close()
        print('SCI_SNAPSHOT '+base64.b64encode(zlib.compress(q.read_bytes())).decode('ascii'))
"""
    output = execute(host, config, [config['python'], '-B', '-c', script, source or ''], 45)
    line = next((line.partition(' ')[2] for line in output.splitlines() if line.startswith('SCI_SNAPSHOT ')), None)
    if line is None:
        raise ScheduleError(f'{host}: source queue snapshot is missing')
    if line == 'absent':
        return False
    target.write_bytes(zlib.decompress(base64.b64decode(line, validate=True)))
    return True


def export(scheduler, path, legacy_root=None, cloud=False, allow_offline=False, cutover=False):
    target = Path(path).resolve()
    if target.exists():
        raise ScheduleError('Export destination already exists')
    source = Path(legacy_root).resolve() if legacy_root else scheduler.root
    if source == target or source in target.parents:
        raise ScheduleError('Keep the export outside the source tree')
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent, prefix='.sci-export-') as folder:
        scratch = Path(folder)
        if legacy_root:
            files, details = legacy_inventory(source)
            details['nodes'] = hosts_from(source)
            details['power'] = legacy_power(source)
            if cutover:
                if any(any(item['attempts'].get(phase) for phase in ('leased', 'running', 'unknown'))
                       for item in details['batches'].values()):
                    raise ScheduleError('Wait for old computing leases to drain before the cutover snapshot')
                with closing(sqlite3.connect((source / 'gpu-pool.sqlite3').as_uri() + '?mode=ro', uri=True)) as db:
                    pause = db.execute("SELECT value FROM pool_state WHERE key='paused'").fetchone()
                    if pause != ('true',):
                        raise ScheduleError('Pause old claims before the cutover snapshot')
            if cloud:
                for token, transfer in details['transfer'].items():
                    node = details['nodes'].get(transfer['host'])
                    if node:
                        copy = scratch / (token + '.sqlite3')
                        try:
                            found = cloud_queue(transfer['host'], node['config'], transfer['source'], copy)
                        except (OSError, RuntimeError, ValueError) as error:
                            if not allow_offline:
                                raise
                            transfer.update(source_queue='unavailable', error=str(error))
                        else:
                            transfer['source_queue'] = 'copied' if found else 'absent'
                        if transfer['source_queue'] == 'copied':
                            files[f'legacy/transfer/{token}/source.sqlite3'] = copy
            kind = 'legacy'
        else:
            if not scheduler.path.is_file():
                raise ScheduleError('Workspace is not initialized')
            details = {}
            files = {'schedule.sqlite3': scheduler.path}
            for directory in ('batches', 'legacy'):
                files.update(collect(source / directory, directory))
            if (source / 'import.json').is_file():
                files['import.json'] = source / 'import.json'
            kind = 'native'
        manifest = {'version': VERSION, 'kind': kind, 'details': details, 'files': {}}
        stage = scratch / 'bundle.zip'
        guard = scheduler.transaction() if not legacy_root else nullcontext()
        with guard, ZipFile(stage, 'w', ZIP_DEFLATED) as bundle:
            for index, (member, original) in enumerate(sorted(files.items())):
                item = original
                if original.suffix == '.sqlite3':
                    item = scratch / f'db-{index}.sqlite3'
                    db_copy(original, item)
                manifest['files'][member] = digest_file(item)
                bundle.write(item, member)
            bundle.writestr('manifest.json', encode(manifest))
        os.replace(stage, target)
    return {'path': str(target), 'sha256': digest_file(target), 'files': len(manifest['files']),
            'batches': details.get('batches'),
            'source_queues': {token: {'host': entry['host'], 'state': entry.get('source_queue', 'not_requested')}
                              for token, entry in details.get('transfer', {}).items()}}


def restore(scheduler, path, dry_run=False, runner_path=None, runtime=None, python=None):
    source = Path(path).resolve()
    bundle_sha = digest_file(source)
    marker = scheduler.root / 'import.json'
    if marker.is_file() and json.loads(marker.read_text(encoding='utf-8')).get('sha256') == bundle_sha:
        return {'already_imported': True, 'sha256': bundle_sha, 'workspace': str(scheduler.root)}
    if scheduler.root.exists() and any(scheduler.root.iterdir()):
        raise ScheduleError('Import requires a new workspace or the identical import identity')
    if scheduler.root.parent.exists():
        parent = nullcontext(scheduler.root.parent)
    elif dry_run:
        parent = TemporaryDirectory(prefix='sci-verify-')
    else:
        scheduler.root.parent.mkdir(parents=True, exist_ok=True)
        parent = nullcontext(scheduler.root.parent)
    with parent as staging_parent, TemporaryDirectory(dir=staging_parent, prefix='.sci-import-') as folder:
        staged = Path(folder) / 'workspace'
        staged.mkdir()
        with ZipFile(source) as bundle:
            manifest = json.loads(bundle.read('manifest.json'))
            names = bundle.namelist()
            if manifest['version'] != VERSION or manifest['kind'] not in ('legacy', 'native') or (
                    len(names) != len(set(names)) or set(names) != {'manifest.json', *manifest['files']}):
                raise ScheduleError('Unexpected bundle version or file inventory')
            for member, sha in manifest['files'].items():
                relative(member)
                target = staged / member
                target.parent.mkdir(parents=True, exist_ok=True)
                with bundle.open(member) as stream, target.open('xb') as output:
                    shutil.copyfileobj(stream, output)
                if digest_file(target) != sha:
                    raise ScheduleError(f'Checksum mismatch: {member}')
        details = manifest['details']
        target_scheduler = Scheduler(staged)
        if manifest['kind'] == 'legacy':
            target_scheduler.init()
            for batch, item in details['batches'].items():
                name(batch)
                target_scheduler.open(batch)
                if item['closed']:
                    target_scheduler.close(batch)
            if runner_path or runtime:
                if not runner_path or not runtime:
                    raise ScheduleError('Supply both the new runner path and runtime root')
                for host, old in details['nodes'].items():
                    if old['state'] == 'retired':
                        continue
                    config = {k: v for k, v in old['config'].items() if k in (
                        'python', 'route', 'outbox', 'transfer_config', 'transfer_instance',
                        'transfer_state', 'console_instance')}
                    if python:
                        config['python'] = python
                    target_scheduler.node('register', host, {**config, 'runner': runner_path, 'runtime': runtime})
                    if old['state'] == 'draining':
                        target_scheduler.node('drain', host)
                intent = details.get('power') or {}
                if intent.get('target') and intent.get('batches'):
                    with target_scheduler.transaction() as db:
                        for node in intent['participants']:
                            recorded = intent['nodes'].get(node)
                            state = ('complete' if recorded == intent['target'] else
                                     'stopped' if recorded == 'stopped' else
                                     'checked' if intent.get('runtime_checked') else 'draining')
                            request = {'target': intent['target'], 'stage': state, 'folder': intent['batches'][0]}
                            db.execute("UPDATE node SET state='draining',power=? WHERE id=?", (encode(request), node))
            (staged / 'legacy' / 'manifest.json').write_text(encode(details), encoding='utf-8')
        else:
            target_scheduler.status()
        (staged / 'import.json').write_text(encode({'sha256': bundle_sha, 'kind': manifest['kind']}), encoding='utf-8')
        if not dry_run:
            if scheduler.root.exists():
                scheduler.root.rmdir()
            try:
                staged.rename(scheduler.root)
            except PermissionError:
                if os.name != 'nt':
                    raise
                install_windows(staged, scheduler.root)
    return {'sha256': bundle_sha, 'dry_run': dry_run, 'kind': manifest['kind'], 'files': len(manifest['files']),
            'batches': details.get('batches'), 'workspace': str(scheduler.root)}


def install_windows(source, root):
    # Some Windows volumes disallow renaming directories across parents.
    root.mkdir()
    directories, files = [root], []
    try:
        members = sorted(source.rglob('*'), key=lambda path: (path.name in ('schedule.sqlite3', 'import.json'),
                         path.name == 'import.json', len(path.relative_to(source).parts)))
        for file in members:
            output = root / file.relative_to(source)
            if file.is_dir():
                output.mkdir()
                directories.append(output)
            else:
                with output.open('xb') as destination, file.open('rb') as original:
                    files.append(output)
                    shutil.copyfileobj(original, destination)
    except BaseException:
        for file in reversed(files):
            file.unlink()
        for directory in reversed(directories):
            directory.rmdir()
        raise


def legacy(scheduler, batch, action, payload=None):
    from harness import Batch, dispatch, remote_run, shared_claim
    from pool import Pool
    from orchestrator import probe
    from scheduler import one
    path = scheduler.root / 'legacy' / 'experiments' / name(batch)
    ledger = Batch(path)
    payload = {} if payload is None else dict(payload)
    if not ledger.path.is_file():
        raise ScheduleError('Batch has no imported legacy ledger')
    if action == 'retry-evaluation':
        lease = payload['retry_evaluation']
        row, node = ledger.run_request(lease)
        if row['phase'] not in ('evaluation_needed', 'leased', 'running', 'unknown') or row['verdict']:
            raise ScheduleError('Legacy lease is ineligible for evaluation recovery')
        host = node['id']
        facts = probe(scheduler, [host])[0]
        with scheduler.transaction() as db:
            existing = db.execute('SELECT 1 FROM occupancy WHERE lease=?', (lease,)).fetchone()
            if not existing:
                registered = one(db, 'SELECT * FROM node WHERE id=?', (host,), 'node')
                if registered['state'] != 'active' or registered['power'] or scheduler.node_busy(
                        db, host, include_storage=False) or facts.get('compute_pids') != []:
                    raise ScheduleError('Legacy evaluation requires an idle exclusive host')
                if not {'max_runs', 'vram_mib'} <= json.loads(registered['config']).keys():
                    raise ScheduleError('Configure the host capacity first')
                if facts.get('revision') != registered['revision'] or not facts.get('gpu_uuid'):
                    raise ScheduleError('Legacy evaluation requires a current GPU observation')
                db.execute('INSERT INTO occupancy VALUES (?,?,?,?,?,0,?,0)',
                           (lease, host, batch, row['comparison'], 'exclusive', facts['gpu_uuid']))
        if row['phase'] == 'evaluation_needed':
            try:
                shared_claim(Pool(path.parent), ledger, {**payload, 'node': host, 'identifier': row['comparison']},
                             allow_paused=True)
            except Exception:
                with scheduler.transaction() as db:
                    db.execute('DELETE FROM occupancy WHERE lease=?', (lease,))
                raise
        result = remote_run(ledger, 'start', lease)
    elif action in LEGACY_OPERATIONS:
        result = dispatch(ledger, action, payload)
    else:
        raise ScheduleError('Legacy mode supports continuation of imported attempts')
    if action in ('watch', 'reconcile', 'retry-evaluation') and result.get('phase') in (
            'finished', 'failed', 'evaluation_needed'):
        with scheduler.transaction() as db:
            db.execute('DELETE FROM occupancy WHERE batch=? AND lease=?', (batch, result['lease']))
    return result


def legacy_storage(scheduler, node):
    root = scheduler.root / 'legacy' / 'experiments'
    if not root.is_dir():
        return {}
    from state import Batch

    return {path.parent.name: blockers for path in root.glob('*/state.sqlite3')
            if not (batch := Batch(path.parent)).is_closed() and (blockers := batch.retirement_blockers(node))}


def legacy_close_check(scheduler, batch):
    path = scheduler.root / 'legacy' / 'experiments' / name(batch)
    if not (path / 'state.sqlite3').is_file():
        return
    from state import Batch

    old = Batch(path)
    if not old.is_closed():
        with old.db(True) as db:
            old.check_close(db)


def dispatch_snapshot(scheduler, batch, operation, payload):
    if operation == 'export':
        return export(scheduler, **payload)
    if operation == 'import':
        return restore(scheduler, **payload)
    if batch is None:
        raise ScheduleError('Specify the imported batch')
    return legacy(scheduler, batch, **payload)
