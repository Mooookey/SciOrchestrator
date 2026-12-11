"""Control entry point for the HER-GF experiment harness."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import csv
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import sqlite3
import subprocess
import sys
from tempfile import NamedTemporaryFile

import archive
from batch_inputs import inputs, plan_digest
from dispatch_context import render_context
from group import Group
from pool import Pool
from reading import render_index
from remote import RemoteError, Route
from state import Batch, CapacityChanged, StateError, encode, timestamp_id


FRAMEWORK = Path(__file__).resolve().parents[2]
DEFAULT_RESEARCH = FRAMEWORK.parent if (FRAMEWORK / 'distribute.py').is_file() else FRAMEWORK
RESEARCH = Path(os.environ.get('SCIORCHESTRATOR_RESEARCH_ROOT', DEFAULT_RESEARCH)).resolve()
GUIDE = FRAMEWORK / 'cur_exp_guidance' / 'harness'
BATCHES = RESEARCH / 'docs' / 'agent' / 'cloud' / 'project' / 'HER-GF' / 'experiments'


def node_for(binding, identifier=None):
    nodes = [node for node in binding['nodes'] if node['enabled'] and (
        identifier is None and node.get('pool_state', 'active') == 'active' or node['id'] == identifier)]
    if len(nodes) != 1:
        raise StateError('Select one configured online node')
    return nodes[0]


def inventory(route, node):
    current = route.call(node, 'probe', {})
    if 'runner_sha256' in node:
        if current['node'] != node['id'] or current['runner_sha256'] != node['runner_sha256']:
            raise StateError('Remote host alias or runner digest differs from the binding')
    elif current['node'] != node['id'] or current['gpu'].split(',')[0] != node['gpu_uuid']:
        raise StateError('Remote route does not match the legacy GPU binding')
    return current


def probe_nodes(binding):
    def probe(node):
        try:
            with Route(node['route']) as route:
                return {'ok': True, **inventory(route, node)}
        except (OSError, KeyError, RuntimeError, ValueError) as error:
            return {'node': node['id'], 'ok': False, 'error': str(error)}

    nodes = [node for node in binding['nodes'] if node['enabled'] and node.get('pool_state') != 'retired']
    if not nodes:
        return []
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        return list(pool.map(probe, nodes))


ASSET_PROBE = '''
import importlib.metadata, json, pathlib, subprocess, sys, tempfile, yaml
import torch, tinycudann, lpips, diff_gaussian_rasterization._C, simple_knn._C
from hergf.config import resolve_config
from hergf.data.dynerf import ObservationIndex
runner = pathlib.Path(sys.argv[2])
with tempfile.TemporaryDirectory(prefix='hergf-node-check-') as folder:
    path = pathlib.Path(folder) / 'config.yaml'
    path.write_text(yaml.safe_dump(json.loads(sys.argv[1])))
    index = ObservationIndex(resolve_config(str(path)))
def revision(path):
    return subprocess.check_output(['git', '-C', str(path), 'rev-parse', 'HEAD'], text=True).strip()
print('HERGF_ASSETS ' + json.dumps({
    'commit': revision(pathlib.Path.cwd()), 'runner': revision(runner.parents[1]),
    'poses_sha256': index.manifest['poses_sha256'], 'point_cloud_sha256': index.manifest['point_cloud_sha256'],
    'counts': {key: len(rows) for key, rows in index.splits.items()}, 'observation_digest': index.digest,
    'runtime': [sys.version.split()[0], torch.__version__, torch.version.cuda,
                importlib.metadata.version('tinycudann'), list(torch.cuda.get_device_capability(0))]
}))
'''


def assets(route, node, config, binding):
    command = 'cd ' + shlex.quote(node['repository']) + ' && ' + shlex.join([
        'env', f"CUDA_VISIBLE_DEVICES={node['gpu']}", node['python'], '-B', '-c', ASSET_PROBE,
        json.dumps(config), node['runner']])
    reply = route.execute(command, 40)
    for block in reply.get('content', []):
        for line in block.get('text', '').splitlines():
            if line.startswith('HERGF_ASSETS '):
                facts = json.loads(line.partition(' ')[2])
                if facts['commit'] != binding['baseline'] or any(
                        facts[key] != binding['input'][key]
                        for key in ('poses_sha256', 'point_cloud_sha256', 'counts')):
                    raise StateError(f"Batch baseline or data differs on {node['id']}")
                if node.get('runner_sha') and facts['runner'] != node['runner_sha']:
                    raise StateError(f"Runner revision differs on {node['id']}")
                return facts
    raise StateError(f"Asset or CUDA preflight did not complete on {node['id']}")


def add_node(batch, node):
    binding = batch.binding()
    if 'plan_ref' in binding:
        raise StateError('New batches bind both hosts at open')
    if node.get('enabled') is not True or type(node.get('gpu')) is not int or node['gpu'] < 0:
        raise StateError('Supply an enabled node and its physical GPU index')
    if not re.fullmatch(r'GPU-(?:[0-9a-f]{8}-)(?:[0-9a-f]{4}-){3}[0-9a-f]{12}', node['gpu_uuid']):
        raise StateError('Supply the verified GPU UUID')
    for key in ('repository', 'root', 'runner', 'python', 'outbox', 'transfer_state'):
        if not PurePosixPath(node[key]).is_absolute():
            raise StateError(f'Supply an absolute Linux path for {key}')
    for key in ('expected_bytes', 'package_bytes', 'reserve_bytes'):
        if type(node[key]) is not int or node[key] <= 0:
            raise StateError(f'Invalid capacity estimate: {key}')
    if not re.fullmatch(r'[a-f0-9]{40}', node['runner_sha']):
        raise StateError('Supply the verified runner commit')
    if node not in binding['nodes']:
        config = json.loads((batch.directory / binding['config']).read_text(encoding='utf-8-sig'))
        peer = next(n for n in binding['nodes'] if n['enabled'])
        with Route(peer['route']) as route:
            source = inventory(route, peer)
            baseline = assets(route, peer, config, binding)
        with Route(node['route']) as route:
            device = inventory(route, node)
            candidate = assets(route, node, config, binding)
        if device['host'] == source['host']:
            raise StateError('This dual-node batch requires a distinct host and independent data disk')
        for key in ('observation_digest', 'runtime'):
            if candidate[key] != baseline[key]:
                raise StateError(f"Node {node['id']} differs on {key}")
        minimum = sum(node[key] for key in ('expected_bytes', 'package_bytes', 'reserve_bytes'))
        if device['free_bytes'] < minimum:
            raise StateError('Candidate node does not have room for one run and its archive')
        transfer, _ = archive.transfer_config(node)
        if (Path(transfer['archive_root']).resolve() != Path(binding['archive_root']).resolve()
                or transfer['drive_root'] != binding['quark_root'] or not transfer.get('ssh_identity')):
            raise StateError('Candidate Transfer requires the shared archive roots and a dedicated SSH key')
        if any(Path(n['transfer_config']).resolve().parent == Path(node['transfer_config']).resolve().parent
               for n in binding['nodes']):
            raise StateError('Candidate Transfer requires a separate local runtime directory')
        checks = subprocess.run([node['transfer_python'], '-B',
                                 str(FRAMEWORK / 'tools/research-transfer/transfer.py'), '--config',
                                 node['transfer_config'], 'doctor', '--panel'], capture_output=True,
                                encoding='utf-8', timeout=90, check=False)
        if checks.returncode:
            raise StateError(f"Transfer preflight could not run for {node['id']}")
        results = json.loads(checks.stdout)
        missing = {key: results.get(key) for key in ('cloud_queue', 'archive_volume', 'panel')
                   if results.get(key) != 'ready'}
        if missing:
            raise StateError(f"Transfer preflight failed for {node['id']}: {missing}")
    batch.add_node(node)
    target = batch.directory / 'binding.json'
    with batch.write() as db:
        binding = batch.meta(db, 'binding')
        with NamedTemporaryFile(mode='w', encoding='utf-8', dir=target.parent, delete=False) as out:
            staged = Path(out.name)
        try:
            staged.write_text(json.dumps(binding, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
            staged.replace(target)
        finally:
            staged.unlink(missing_ok=True)
    return {'node': node['id'], 'nodes': [n['id'] for n in binding['nodes']], 'binding': str(target)}


def remote_run(batch, action, lease):
    row, node = batch.run_request(lease)
    request = json.loads(row['request'])
    try:
        with Route(node['route']) as route:
            query = {'lease': lease, 'after': row['sequence']}
            if action == 'watch':
                result = route.call(node, 'wait', {**query, 'seconds': 40}, timeout=50)
            elif action == 'reconcile':
                result = route.call(node, 'reconcile', query)
            else:
                if row['phase'] not in ('leased', 'unknown', 'running'):
                    raise StateError('This attempt does not have a GPU lease')
                if row['result'] and json.loads(row['result'])['kind'] == 'evaluation_needed':
                    request['retry_evaluation'] = True
                result = route.call(node, 'start', request)
    except RemoteError:
        batch.observe(lease, [], reachable=False)
        raise
    remote_status = result['status']
    updated = batch.observe(lease, result['events'], reachable=remote_status != 'unknown',
                            runner_status=remote_status)
    updated.pop('request')
    updated['runner'] = remote_status
    if 'process' in result:
        updated['process'] = result['process']
    return updated


def submit_archive(batch, lease):
    row, node = batch.run_request(lease)
    if row['phase'] != 'finished':
        raise StateError('Only a finished run can be archived')
    known = next(((facts, receipt) for key, facts, receipt in batch.transfers() if key == lease), None)
    if known:
        facts, receipt = known
        if receipt:
            return receipt
    else:
        binding = batch.binding()
        group = binding.get('group')
        reference = group and binding['batch'] == group['batches'][0] and row['comparison'] == group['reference']
        with Route(node['route']) as route:
            facts = archive.package_facts(route.call(node, 'seal', {'lease': lease, 'reference': bool(reference)},
                                                     timeout=480), node)
        batch.archive(lease, facts)
    archive.submit(node, facts)
    return facts


def release(batch, lease):
    node = batch.run_request(lease)[1]
    known = next(((facts, receipt) for key, facts, receipt in batch.transfers() if key == lease), None)
    if not known or not known[1]:
        raise StateError('Cloud originals require a completed archive receipt')
    facts, _ = known
    receipt = archive.inspect(node, facts).get('receipt')
    if not receipt:
        raise StateError('Cannot verify the batch archive receipt before reclamation')
    group = Group(batch)
    with group.locked() as db:
        group.guard_reclaim(db, lease)
        batch.reclaim(lease)
    request = {'lease': lease, 'receipt': receipt}
    if 'transfer_state' in node:
        request['transfer_state'] = node['transfer_state']
    with Route(node['route']) as route:
        result = route.call(node, 'release', request, timeout=240)
    if (result.get('released') is not True or result.get('receipt') != facts['id']
            or result.get('relative') != facts['relative']):
        raise StateError('Source node did not confirm reclamation for this package')
    batch.reclaim(lease, finish=True)
    return result


def output_index(batch):
    target = batch.directory / 'runs.tsv'
    staging = target.with_suffix('.tsv.partial')
    fields = ('exp', 'comparison', 'number', 'node', 'lease', 'commit', 'relative', 'phase',
              'verdict', 'evidence', 'archive_id', 'archive_file', 'reclaim_state', 'reclaim_reason')
    binding = batch.binding()
    modern = 'plan_ref' in binding
    if modern:
        fields += ('netdisk_path', 'archive_sha256')
    with staging.open('w', encoding='utf-8', newline='') as stream:
        rows = csv.DictWriter(stream, fields, delimiter='\t', extrasaction='ignore')
        rows.writeheader()
        for record in batch.status()['attempts']:
            receipt = record['receipt'] or {}
            row = {**record, 'archive_file': receipt.get('local_file')}
            if modern and receipt:
                row.update(netdisk_path='/'.join((binding['quark_root'], receipt['drive_relative'], receipt['name'])),
                           archive_sha256=receipt['sha256'])
            rows.writerow(row)
    staging.replace(target)
    return target


def completion_index(batch):
    state = batch.status()
    stamp = datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M')
    lines = [f"# HER-GF 加速实验批次 {state['batch']} 完成索引", '', f'记录时间　{stamp}（北京时间）',
             '', '逐 run 的实际提交、证据及归档位置见 [runs.tsv](runs.tsv)。', '',
             '| 族 | 使用额度 | 交接 |', '|---|---:|---|']
    for family in state['families']:
        if family['allowance']:
            handoff = family['handoff']
            link = f'[最近交接]({handoff})' if handoff else '逐项证据见下方'
            lines.append(f"| {family['exp']} | {family['used']} / {family['allowance']} | {link} |")
    for family in state['families']:
        if family['items']:
            lines.extend(['', f"## {family['exp']}", ''])
            lines.extend(f"- {item['id']} · {item['outcome']} · [证据]({item['evidence']})"
                         for item in family['items'])
    if 'plan_ref' in batch.binding():
        deferred = [family['exp'] for family in state['families'] if not family['allowance']]
        if deferred:
            lines.extend(['', '待指令实验族 ' + '、'.join(deferred)])
    else:
        lines.extend(['', '待指令项包括 EXP11–13、EXP06 原生 Hash 和 EXP18 CE3。'])
    target = batch.directory / 'COMPLETED.md'
    temp = target.with_suffix('.md.partial')
    temp.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    temp.replace(target)
    return target


def context(batch, session=None, exp=None, role=None, lease=None, commit=None, stage=None,
            comparison=None, prior_lease=None, task=None):
    focus = batch.context(session=session, exp=exp, role=role, lease=lease, commit=commit,
                          stage=stage, comparison=comparison, prior_lease=prior_lease, task=task)
    if focus:
        return render_context(batch, focus, GUIDE, RESEARCH, Path(__file__))
    return None


def hook(event, root=BATCHES):
    name = event.get('hook_event_name')
    if name == 'SessionStart' and event.get('source') in ('compact', 'resume'):
        session, stage = event.get('session_id'), 'resume'
    elif name == 'SubagentStart':
        session, stage = event.get('agent_id'), None
    else:
        return None
    if not session:
        return None
    workspace = None
    if root == BATCHES:
        workspace = os.environ.get('SCIORCHESTRATOR_WORKSPACE')
        workspace_pointer = RESEARCH / '.sci-orchestrator-workspace'
        if not workspace and workspace_pointer.is_file():
            workspace = workspace_pointer.read_text(encoding='utf-8-sig').strip()
    if workspace:
        from scheduler import Scheduler, ScheduleError
        scheduler = Scheduler(workspace)
        if scheduler.path.is_file():
            try:
                scope = scheduler.context(None, session)
            except ScheduleError as error:
                if str(error) != 'Unknown session':
                    raise
            else:
                return {'hookSpecificOutput': {'hookEventName': name, 'additionalContext': encode(scope)}}
            imported = scheduler.root / 'legacy' / 'experiments'
            if imported.is_dir():
                root = imported
    matches = []
    groups = {}
    matched = set()
    for path in root.glob('????????-??????/state.sqlite3'):
        batch = Batch(path.parent)
        try:
            focus = batch.context(session=session, stage=stage)
        except (OSError, ValueError, sqlite3.Error):
            continue
        if focus is None:
            continue
        try:
            result = render_context(batch, focus, GUIDE, RESEARCH, Path(__file__))
        except (OSError, ValueError, sqlite3.Error) as error:
            result = f'批次 {batch.directory.name} 上下文恢复失败。先交回主调度核对状态。\n{error}'
        matches.append(result)
        matched.add(batch.directory.name)
        if focus['role'] == 'root' and (spec := batch.binding().get('group')):
            groups[tuple(spec['batches'])] = batch
    if len(matches) == 1:
        return {'hookSpecificOutput': {'hookEventName': name, 'additionalContext': matches[0]}}
    if len(groups) == 1:
        core, batch = next(iter(groups.items()))
        group = Group(batch)
        with group.connect() as db:
            members = {member.directory.name for member in group.members(db)}
        if set(core) <= matched <= members:
            return {'hookSpecificOutput': {'hookEventName': name, 'additionalContext': '\n\n'.join(matches)}}
    return None


def index_target(batch):
    target = batch.directory / 'INDEX.md'
    if target.is_symlink() or (target.exists() and not target.read_text(encoding='utf-8-sig').startswith(
            '<!-- Generated by Harness render-index from matrix.json -->')):
        raise StateError(f'Batch index is reserved for generated reading material: {target}')
    return target


def write_reading_index(batch, binding, matrix):
    target = index_target(batch)
    plan = (batch.directory / binding['plan_ref']).resolve()
    if plan_digest(plan) != binding['plan_sha256']:
        raise StateError('Scientific plan version differs from plan_sha256')
    markdown = render_index(batch.directory, binding, matrix)
    with NamedTemporaryFile(mode='w', encoding='utf-8', dir=target.parent, delete=False) as out:
        staged = Path(out.name)
        try:
            out.write(markdown)
            out.close()
            staged.replace(target)
        finally:
            staged.unlink(missing_ok=True)
    return target


def verify_node(binding, node, config, retry=False):
    settings, _ = archive.transfer_config(node)
    if (settings.get('archive_mode') != 'drive' or settings['ssh_host'] != node['id'] or
            settings['console_instance'] != node['console_instance'] or settings['drive_root'] != binding['quark_root']):
        raise StateError('Netdisk worker differs from the host, console instance or destination binding')
    with Route(node['route']) as route:
        facts = route.call(node, 'preflight', {
            **{key: binding[key] for key in ('baseline', 'scene_root', 'input')}, 'config': config})
    if facts['node'] != node['id'] or facts['runner_sha256'] != node['runner_sha256']:
        raise StateError('Host alias or runner digest differs from the binding')
    if not facts['outbox_ready'] or facts['gpu_count'] != 1:
        raise StateError('Prepare the outbox and boot with one GPU')
    minimum = node['expected_bytes'] + 2 * node['package_bytes'] + node['reserve_bytes']
    if facts['free_bytes'] < minimum:
        raise StateError(f'Available {facts["free_bytes"]:,} bytes, required {minimum:,} bytes')
    panel = archive.panel_request(node, binding['batch'], 'check', timeout=25, retry=retry)
    if not panel:
        raise StateError('Start the netdisk worker and wait for the batch folder check')
    archive.transfer_modules()
    from worker import run_cloud
    if run_cloud(settings, 'capabilities') != {'instance': node['transfer_instance'], 'netdisk_readback': True}:
        raise StateError('Deploy the new source transfer queue for this host')
    return facts


def preflight(batch, binding, retry=False):
    config, _, _, _, _ = inputs(batch.directory, binding, require_reading=not batch.path.is_file())
    failures = {}
    observed = {}

    with ThreadPoolExecutor(max_workers=len(binding['nodes'])) as pool:
        jobs = {node['id']: pool.submit(verify_node, binding, node, config, retry) for node in binding['nodes']}
        for host, result in jobs.items():
            try:
                observed[host] = result.result()
            except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error) as error:
                failures[host] = str(error)
    if len({entry['host'] for entry in observed.values()}) != len(observed):
        failures['hosts'] = 'Multiple routes identify the same remote host'
    return {'ready': not failures, 'hosts': observed, 'failures': failures}


def verify_admission(batch, node, retry=False):
    binding = batch.frozen_binding()
    return verify_node(binding, node, batch.frozen_config(binding), retry)


def check_retirement_source(node):
    settings, path = archive.transfer_config(node)
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=15)) as db:
        if db.execute("SELECT 1 FROM jobs WHERE stage<>'done'").fetchone():
            raise StateError('Transfer source still has local work')
    archive.transfer_modules()
    from worker import run_cloud
    if any(job['stage'] != 'received' for job in run_cloud(settings, 'status')):
        raise StateError('Transfer source still has unacknowledged jobs')


def batch_power(batch, target, retry=False, seconds=10):
    if target not in ('cpu', 'off'):
        raise StateError('Power target must be cpu or off')
    if type(seconds) is not int or not 0 <= seconds <= 25:
        raise StateError('Power event wait must be between 0 and 25 seconds')
    nodes = batch.binding()['nodes']
    power = batch.begin_power(target)
    if target == 'cpu' and not power.get('runtime_checked'):
        for current in probe_nodes(batch.binding()):
            if not current['ok'] or (current['gpu_count'] != 0 and not current['gpu_idle']):
                raise StateError(f'{current["node"]}: verify the host is reachable with no GPU work before switching')
        power = batch.confirm_power_runtime()
    errors = {}

    def advance(action, stage):
        nonlocal power
        pending = [node for node in nodes if power['nodes'].get(node['id']) not in {stage, 'cpu'}]
        with ThreadPoolExecutor(max_workers=2) as pool:
            requests = [(node, pool.submit(archive.panel_request, node, batch.directory.name, action,
                                          timeout=seconds, retry=retry)) for node in pending]
        for node, request in requests:
            host = node['id']
            try:
                if not request.result():
                    continue
                if stage == 'cpu':
                    with Route(node['route']) as route:
                        facts = inventory(route, node)
                    if facts['gpu_count'] != 0 or not facts['outbox_ready']:
                        raise StateError('Waiting for the correct source to return without a GPU')
                    settings, _ = archive.transfer_config(node)
                    archive.transfer_modules()
                    from worker import run_cloud
                    run_cloud(settings, 'status')
                power = batch.record_power(host, target, stage)
            except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error) as error:
                errors[host] = str(error)

    if target == 'cpu':
        advance('drain-off', 'stopped')
        if set(power['nodes']) == {node['id'] for node in nodes}:
            advance('cpu', 'cpu')
    else:
        advance('final-off', 'off')
    return {**power, 'complete': power['nodes'] == {node['id']: target for node in nodes},
            'errors': errors}


def group_power(group, target, **payload):
    with group.locked() as shared:
        if group.mode(shared) != 'running':
            raise StateError('The group is not open for its final shutdown lifecycle')
        if pending := group.unresolved(shared):
            raise StateError('Conditional families still need disposition: ' + ', '.join(pending))
        members = group.members(shared)
        for member in members:
            with member.db(True) as db:
                if target == 'off':
                    member.check_close(db)
                elif any(db.execute(query).fetchone() for query in (
                        'SELECT 1 FROM item WHERE outcome IS NULL',
                        "SELECT 1 FROM attempt WHERE verdict IS NULL OR phase IN ('leased','running','unknown')",
                        'SELECT 1 FROM node_block')):
                    raise StateError(f'Batch {member.directory.name} still has GPU work')
        result = batch_power(group.primary, target, **payload)
        if result['complete']:
            for member in members[1:]:
                if not member.status()['closed']:
                    with member.write() as db:
                        db.execute("UPDATE meta SET value=? WHERE key='power'", (encode(group.primary.status_power()),))
        return result


def group_operation(batch, command, payload):
    group = Group(batch)
    if not group.spec:
        raise StateError('This batch does not belong to a shared group')
    if command in ('complete-reference', 'publish-artifacts'):
        lease = payload['lease']
        reference = command == 'complete-reference'
        if reference:
            output_index(batch)
        row, node = batch.run_request(lease)
        if row['phase'] != 'finished' or row['verdict'] != 'valid':
            raise StateError('Shared evidence first requires independent settlement')
        with Route(node['route']) as route:
            evidence = route.call(node, 'artifacts', {'lease': lease, 'reference': reference,
                                                     'paths': payload.get('paths', {})}, timeout=60)
        with group.locked() as db:
            group.publish(db, lease, evidence, reference=reference)
            return {'mode': group.mode(db), 'artifacts': list(evidence)}
    with group.locked(require_member=command != 'attach-batch') as db:
        if command == 'attach-batch':
            return group.attach(db, **payload)
        if command == 'resolve-condition':
            return group.resolve(db, **payload)
        if command in ('pause-group', 'resume-group'):
            if group.mode(db) == 'reference':
                raise StateError('Complete B0 and verify its receipt before changing group dispatch')
            mode = 'paused' if command == 'pause-group' else 'running'
            db.execute('UPDATE control SET mode=? WHERE id=1', (mode,))
            return {'mode': group.mode(db)}
        if command == 'freeze-manifest':
            return group.freeze_manifest(db, **payload)
        return group.summary(db)


def shared_claim(pool, batch, payload, *, allow_paused=False):
    payload = dict(payload)
    selected = payload.pop('node', None)
    identifier = payload['identifier']
    prepared = batch.prepared_on(identifier)
    candidates = []
    failures = {}
    for node in batch.binding()['nodes']:
        host = node['id']
        if selected and host != selected:
            continue
        if host not in prepared:
            failures[host] = 'Comparison is not prepared on this host'
        elif node['pool_state'] != 'active' and not (node['pool_state'] == 'draining' and payload.get('retry_evaluation')):
            failures[host] = 'Host is draining or retired'
        else:
            candidates.append(node)
    if selected and not (selected in failures or candidates):
        failures[selected] = 'Host is not admitted for this batch'
    observations = probe_nodes({'nodes': candidates})
    group = Group(batch)
    with pool.locked() as db, group.locked() as shared:
        if pool.power(db)['target']:
            raise StateError('The pool has drained GPU work')
        if pool.paused(db) and not allow_paused:
            raise StateError('The resource pool is paused')
        if Pool.member(db, batch.directory.name) is False:
            raise StateError('Enroll this batch before claiming a GPU')
        for facts in observations:
            host = facts['node']
            if not facts['ok'] or facts['gpu_count'] != 1 or not facts['gpu_idle']:
                failures[host] = facts.get('error', 'The node needs one idle GPU')
                continue
            try:
                node = next(entry for entry in candidates if entry['id'] == host)
                pool.pin_host(db, node, facts['host'])
                group.check_comparison(shared, identifier, host)
                for retry in (False, True):
                    capacity = batch.capacity_snapshot(host)
                    inventory = pool.capacity(db, batch, host, facts)
                    try:
                        request = batch.claim(node=host, capacity=capacity, inventory=inventory, **payload)
                        break
                    except CapacityChanged:
                        if retry:
                            raise
                return {key: request[key] for key in ('comparison', 'attempt', 'lease', 'node',
                                                       'commit', 'relative')}
            except StateError as error:
                failures[host] = str(error)
    raise StateError(encode({'comparison': identifier, 'failures': failures}))


def begin_pool_power(pool, batch, target):
    with pool.locked() as db:
        power = pool.power(db)
        if power['target'] == target:
            return power, pool.power_nodes(db, power)
        members = list(pool.open_batches(db))
        if not any(m.directory == batch.directory for m in members):
            raise StateError('Start pool power operations from an open member')
        groups = {}
        for member in members:
            group = Group(member)
            if group.spec:
                groups[group.path] = group
        for group in groups.values():
            with group.locked(require_member=False) as shared:
                if group.mode(shared) != 'running' or group.unresolved(shared):
                    raise StateError('The shared group still has conditional work or is paused')
        if target == 'cpu' and power['target'] is None:
            batches = [m.directory.name for m in members]
            participants = sorted({node['id'] for name in batches for node in pool.nodes(db, name)
                                   if node['pool_state'] != 'retired'})
            if not participants:
                raise StateError('The power cycle needs at least one participating host')
            for member in members:
                with member.db(True) as state:
                    if any(state.execute(query).fetchone() for query in (
                            'SELECT 1 FROM item WHERE outcome IS NULL',
                            "SELECT 1 FROM attempt WHERE verdict IS NULL OR phase IN ('leased','running','unknown')",
                            'SELECT 1 FROM node_block')):
                        raise StateError(f'{member.directory.name}: GPU work still needs settlement')
            power = {'target': target, 'batches': batches, 'participants': participants,
                     'nodes': {}, 'runtime_checked': False}
        elif target == 'off' and power['target'] == 'cpu' and power['nodes'] == dict.fromkeys(
                power['participants'], 'cpu'):
            for name in power['batches']:
                member = Batch(pool.root / name)
                with member.db(True) as state:
                    member.check_close(state)
            power = {**power, 'target': target, 'nodes': {}}
        else:
            raise StateError('Power request does not follow the pool lifecycle')
        pool.save_power(db, power)
        return power, pool.power_nodes(db, power)


def pooled_power(pool, batch, target, retry=False, seconds=10):
    if target not in ('cpu', 'off') or type(seconds) is not int or not 0 <= seconds <= 25:
        raise StateError('Use a cpu/off target and a wait from 0 to 25 seconds')
    power, nodes = begin_pool_power(pool, batch, target)
    if target == 'cpu' and not power.get('runtime_checked'):
        for facts in probe_nodes({'nodes': nodes}):
            if not facts['ok'] or (facts['gpu_count'] != 0 and not facts['gpu_idle']):
                raise StateError(f"{facts['node']}: verify the host is reachable with no GPU work")
        power = pool.record_power(target)
    errors = {}

    def advance(action, stage):
        nonlocal power
        pending = [node for node in nodes if power['nodes'].get(node['id']) not in {stage, 'cpu'}]
        if not pending:
            return
        with ThreadPoolExecutor(max_workers=len(pending)) as workers:
            jobs = [(node, workers.submit(archive.panel_request, node, power['batches'][0], action,
                                          timeout=seconds, retry=retry)) for node in pending]
            for node, job in jobs:
                try:
                    if not job.result():
                        continue
                    if stage == 'cpu':
                        with Route(node['route']) as route:
                            facts = inventory(route, node)
                        if facts['gpu_count'] != 0 or not facts['outbox_ready']:
                            raise StateError('Waiting for the bound host to return without a GPU')
                        settings, _ = archive.transfer_config(node)
                        archive.transfer_modules()
                        from worker import run_cloud
                        run_cloud(settings, 'status')
                    power = pool.record_power(target, node['id'], stage)
                except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error) as error:
                    errors[node['id']] = str(error)

    if target == 'cpu':
        advance('drain-off', 'stopped')
        if set(power['nodes']) == set(power['participants']):
            advance('cpu', 'cpu')
    else:
        advance('final-off', 'off')
    return {**power, 'complete': power['nodes'] == dict.fromkeys(power['participants'], target), 'errors': errors}


def dispatch(batch, command, payload):
    pool = Pool(batch.directory.parent)
    if command == 'render-index':
        if payload['batch'] != batch.directory.name:
            raise StateError('Binding batch differs from the requested batch')
        _, matrix, _, _, _ = inputs(batch.directory, payload, require_reading=True)
        return {'markdown': render_index(batch.directory, payload, matrix)}
    if command == 'open':
        admission = None
        historical_cards = batch.directory / 'guidance' / 'harness' / 'experiments'
        cards = historical_cards if historical_cards.is_dir() else GUIDE / 'experiments'
        if 'plan_ref' in payload and not batch.path.is_file():
            index_target(batch)
            with pool.locked(initialize=True) as db:
                pool.enroll_existing(db)
                nodes = pool.for_open(db, payload)
            admission = preflight(batch, {**payload, 'nodes': nodes})
            if not admission['ready']:
                raise StateError(encode(admission))
        if 'plan_ref' in payload:
            with pool.locked(initialize=True) as db:
                if admission:
                    if pool.for_open(db, payload) != nodes:
                        raise StateError('Pool membership changed during preflight; retry open')
                    new_nodes = [node for node in payload['nodes'] if not db.execute(
                        'SELECT 1 FROM pool_node WHERE id=?', (node['id'],)).fetchone()]
                    pool.register(db, payload, batch.directory.name, [(node, None) for node in nodes])
                    for node in nodes:
                        pool.pin_host(db, node, admission['hosts'][node['id']]['host'])
                batch.initialize(payload, cards)
                Group(batch, payload).initialize()
                pool.enroll_existing(db)
                if admission:
                    for node in new_nodes:
                        pool.admit(db, batch, node, {}, lambda member, candidate: (
                            admission['hosts'][candidate['id']] if member.directory == batch.directory
                            else verify_admission(member, candidate)))
        else:
            batch.initialize(payload, cards)
            Group(batch, payload).initialize()
        result = {'batch': batch.directory.name, 'state': str(batch.path)}
        if matrix := batch.reading_matrix():
            result['reading_index'] = str(write_reading_index(batch, payload, matrix))
        return result
    if command == 'status':
        result = batch.status(payload.get('exp'))
        if not result['closed'] and pool.path.is_file():
            with pool.connect(read=True) as db:
                if pool.member(db, batch.directory.name):
                    result['pool'] = pool.summary(db)
                    result['power'] = result['pool']['power']
        return result
    if command in ('pool-migrate', 'pool-status', 'pause-pool', 'resume-pool', 'remove-node') or (
            command in ('add-node', 'power', 'claim') and 'plan_ref' in batch.frozen_binding()):
        if command == 'pool-status':
            with pool.connect(read=True) as db:
                return pool.summary(db)
        if command in ('pool-migrate', 'pause-pool', 'resume-pool', 'add-node', 'remove-node') or not pool.path.is_file():
            with pool.locked(initialize=True) as db:
                pool.enroll_existing(db)
                if command == 'pool-migrate':
                    if payload.get('pause') is True:
                        pool.pause(db, True)
                    return pool.summary(db)
                if command in ('pause-pool', 'resume-pool'):
                    pool.pause(db, command == 'pause-pool')
                    return pool.summary(db)
                if command == 'remove-node':
                    return pool.remove(db, payload['node'], check_retirement_source)
                if command == 'add-node':
                    return pool.admit(db, batch, payload['node'], payload.get('roots', {}),
                                      lambda member, node: verify_admission(member, node, payload.get('retry', False)))
        if command == 'claim':
            return shared_claim(pool, batch, payload)
        if command == 'power':
            return pooled_power(pool, batch, **payload)
    if command == 'preflight':
        return preflight(batch, payload['binding'], payload.get('retry', False))
    if command in ('group-status', 'complete-reference', 'publish-artifacts', 'freeze-manifest', 'pause-group', 'resume-group',
                   'attach-batch', 'resolve-condition'):
        if command == 'attach-batch' and pool.path.is_file():
            with pool.locked() as db:
                if pool.power(db)['target']:
                    raise StateError('Conditional membership is frozen during pool power operations')
                return group_operation(batch, command, payload)
        return group_operation(batch, command, payload)
    if command == 'power':
        group = Group(batch)
        if group.spec:
            return group_power(group, **payload)
        return batch_power(batch, **payload)
    if command == 'add-node':
        return add_node(batch, payload['node'])
    if command == 'probe' and payload.get('all') is True:
        return {'nodes': probe_nodes(batch.binding())}
    if command in ('start', 'reconcile', 'watch'):
        if command == 'start':
            group = Group(batch)
            if group.spec:
                row, _ = batch.run_request(payload['lease'])
                with group.locked() as db:
                    group.check_comparison(db, row['comparison'], row['node'])
        return remote_run(batch, command, payload['lease'])
    if command == 'submit-archive':
        return submit_archive(batch, payload['lease'])
    if command == 'archive-wait':
        return archive.wait(batch, **payload)
    if command == 'release':
        return release(batch, payload['lease'])
    if command == 'index':
        return {'runs': str(output_index(batch))}
    if command == 'close':
        if not batch.is_closed():
            if pool.path.is_file() and 'plan_ref' in batch.frozen_binding():
                with pool.locked() as db:
                    batch.close(pool.power(db))
            else:
                batch.close()
        return {'closed': True, 'runs': str(output_index(batch)), 'index': str(completion_index(batch))}
    if command == 'context':
        return {'context': context(batch, **payload)}
    if command in ('probe', 'provision', 'prepare', 'claim'):
        node = node_for(batch.binding(), payload.pop('node', None))
        with Route(node['route']) as route:
            if command == 'probe':
                return inventory(route, node)
            if command == 'provision':
                return route.call(node, 'provision', {'exp': payload['exp'],
                                                    'baseline': batch.binding()['baseline'],
                                                    **({'batch': batch.directory.name} if 'runner_sha256' in node else {})})
            if command == 'prepare':
                if node.get('pool_state', 'active') != 'active':
                    raise StateError('Prepare requires an active node')
                config = payload.pop('config_file', None)
                if config:
                    payload['config'] = json.loads(Path(config).read_text(encoding='utf-8-sig'))
                binding = batch.binding()
                verified = route.call(node, 'verify', {
                    'exp': payload['exp'], 'commit': payload['commit'], 'config': payload['config'],
                    'baseline': binding['baseline'], 'input': binding['input'],
                    **({key: binding[key] for key in ('seed', 'scene_root')} if 'plan_ref' in binding else {}),
                    'deployment': payload.get('deployment')})
                payload['config'] = verified['config']
                row = batch.prepare(node=node['id'], **payload)
                return {key: row[key] for key in ('id', 'exp', 'item', 'reference')}
            group = Group(batch)
            with group.locked() as db:
                group.check_comparison(db, payload['identifier'], node['id'])
                for retry in (False, True):
                    capacity = batch.capacity_snapshot(node['id'])
                    present = group.capacity(node['id'], inventory(route, node), shared=db)
                    try:
                        request = batch.claim(node=node['id'], capacity=capacity, inventory=present, **payload)
                        break
                    except CapacityChanged:
                        if retry:
                            raise
            return {key: request[key] for key in ('comparison', 'attempt', 'lease', 'node', 'gpu',
                                                  'commit', 'relative') if key in request}
    method = {'bind-root': batch.bind_root, 'bind-archive': batch.bind_archive,
              'archive-handoff': batch.archive_handoff, 'assign': batch.assign, 'handoff': batch.handoff,
              'settle': batch.settle, 'coverage': batch.coverage, 'block': batch.block}[command]
    return method(**payload) or {'ok': True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--batch')
    parser.add_argument('--input', type=Path, help='JSON payload from a file, or - for stdin')
    parser.add_argument('command', choices=(
        'open', 'preflight', 'plan-digest', 'render-index', 'add-node', 'status', 'bind-root', 'bind-archive', 'archive-handoff',
        'pool-migrate', 'pool-status', 'pause-pool', 'resume-pool', 'remove-node',
        'assign', 'handoff', 'context', 'probe', 'provision', 'prepare', 'power',
        'group-status', 'complete-reference', 'publish-artifacts', 'freeze-manifest', 'pause-group', 'resume-group',
        'attach-batch', 'resolve-condition',
        'claim', 'start', 'watch', 'reconcile', 'settle', 'coverage', 'block', 'submit-archive',
        'archive-wait', 'release', 'index', 'close', 'hook'))
    args = parser.parse_args()
    try:
        if args.command == 'hook':
            result = hook(json.loads(sys.stdin.buffer.read().decode('utf-8-sig')))
            if result:
                print(encode(result))
            return 0
        if args.command == 'plan-digest':
            print(plan_digest(args.input.resolve()))
            return 0
        if args.batch is None:
            parser.error('--batch is required')
        batch = Batch(BATCHES / timestamp_id(args.batch))
        payload = {}
        if args.input:
            raw = (sys.stdin.buffer.read().decode('utf-8-sig') if str(args.input) == '-' else
                   args.input.read_text(encoding='utf-8-sig'))
            payload = json.loads(raw)
        result = dispatch(batch, args.command, payload)
        if args.command == 'render-index':
            sys.stdout.buffer.write(result['markdown'].encode('utf-8'))
        else:
            print(json.dumps(result, ensure_ascii=True, indent=2))
        return 0
    except (OSError, RuntimeError, ValueError, KeyError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        print(encode({'error': str(error)}), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
