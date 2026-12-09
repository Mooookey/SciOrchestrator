"""Single-GPU experiment runner for HER-GF."""
import argparse
from contextlib import closing, contextmanager
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import select
import shutil
import socket
import sqlite3
import subprocess
import sys
import tarfile
import time
from uuid import uuid4


def canonical(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def atomic(path, value):
    write_text(path, canonical(value) + '\n')


def write_config(path, value):
    import yaml
    write_text(path, yaml.safe_dump(value, sort_keys=True))


def write_text(path, value):
    staging = path.with_name('.' + path.name + '-' + uuid4().hex)
    try:
        with staging.open('x', encoding='utf-8') as stream:
            stream.write(value)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(staging, path)
    finally:
        staging.unlink(missing_ok=True)


def digest(path):
    hasher = hashlib.sha256()
    with path.open('rb') as stream:
        for data in iter(lambda: stream.read(2**20), b''):
            hasher.update(data)
    return hasher.hexdigest()


@contextmanager
def lock(path, blocking=True):
    with path.open('a+') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        yield stream


def identity(pid):
    try:
        stat = Path('/proc/{}/stat'.format(pid)).read_text().rsplit(')', 1)[1].split()
        if stat[0] != 'Z':
            return Path('/proc/sys/kernel/random/boot_id').read_text().strip() + ':' + stat[19]
    except (FileNotFoundError, ProcessLookupError, IndexError):
        pass
    return None


def checked_path(root, child):
    path = root / child
    if root not in path.resolve().parents or path != path.resolve():
        raise ValueError('Path escaped its bound root or uses a symlink')
    return path


class StageError(RuntimeError):
    def __init__(self, stage, message, returncode=1):
        super().__init__(message)
        self.stage = stage
        self.returncode = returncode


class Runner:
    def __init__(self, args):
        self.args = args
        self.root = args.root.resolve()
        self.repository = args.repository.resolve()
        self.outbox = args.outbox.resolve()
        self.shared_gpu_lock = getattr(args, 'shared_gpu_lock', False)
        self.gpu_lock = (Path(__file__).resolve().parents[2] / 'runtime' if self.shared_gpu_lock
                         else self.root) / 'gpu-0.lock'

    def git(self, checkout, *arguments):
        return subprocess.check_output(['git', '-C', str(checkout), *arguments],
                                       text=True, stderr=subprocess.PIPE).strip()

    def checkout(self, exp):
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', exp):
            raise ValueError('Family is outside the active harness scope')
        return self.root / 'worktrees' / exp

    def provision(self, request):
        exp, baseline = request['exp'], request['baseline']
        checkout = self.checkout(exp)
        if self.git(self.repository, 'rev-parse', baseline + '^{commit}') != baseline:
            raise ValueError('Base commit is missing')
        if not checkout.exists():
            checkout.parent.mkdir(parents=True, exist_ok=True)
            self.git(self.repository, 'worktree', 'add', '-b', 'codex/' + request.get('batch', 'accel') + '-' + exp.lower(),
                     str(checkout), baseline)
        head = self.git(checkout, 'rev-parse', 'HEAD')
        self.git(checkout, 'merge-base', '--is-ancestor', baseline, head)
        return {'checkout': str(checkout), 'commit': head, 'branch': self.git(checkout, 'branch', '--show-current')}

    def apps(self):
        return subprocess.check_output(['nvidia-smi',
            '--query-compute-apps=pid', '--format=csv,noheader,nounits'], text=True).strip()

    def inventory(self):
        probe = subprocess.run(['nvidia-smi', '--query-gpu=index', '--format=csv,noheader'],
                               capture_output=True, text=True) if shutil.which('nvidia-smi') else None
        devices = probe.stdout.split() if probe and probe.returncode == 0 else []
        disk = next(p for p in (self.root, *self.root.parents) if p.is_dir())
        return {'node': self.args.node, 'host': socket.gethostname(), 'gpu_count': len(devices),
                'gpu_idle': len(devices) == 1 and not self.apps(),
                'free_bytes': shutil.disk_usage(disk).free, 'outbox_ready': self.outbox.is_dir(),
                'runner_sha256': digest(Path(__file__))}

    def preflight(self, request):
        baseline = request['baseline']
        if not re.fullmatch('[a-f0-9]{40}', baseline) or self.git(
                self.repository, 'rev-parse', baseline + '^{commit}') != baseline:
            raise ValueError('Formal baseline is missing from the repository')
        data = Path(request['scene_root'])
        point_cloud = checked_path(data, Path(request['config']['data']['point_cloud']))
        if (digest(data / 'poses_bounds.npy') != request['input']['poses_sha256'] or
                digest(point_cloud) != request['input']['point_cloud_sha256']):
            raise ValueError('Batch data does not match its input hashes')
        if not os.access(self.args.python, os.X_OK):
            raise ValueError('Configured Python is unavailable')
        return self.inventory()

    def task(self, lease):
        if not isinstance(lease, str) or not re.fullmatch(r'[a-f0-9]{32}', lease):
            raise ValueError('Invalid lease token')
        return self.root / 'tasks' / lease

    def output(self, spec):
        parts = PurePosixPath(spec['relative']).parts
        if (len(parts) != 5 or parts[0] != spec['batch'] or
                parts[1] != spec.get('folder', parts[1]) or
                parts[2:4] != ('scenes', spec.get('scene', 'cut_roasted_beef')) or
                parts[4] != '{}-a{:02d}'.format(spec['variant'], spec['attempt']) or
                not all(re.fullmatch(r'[\w-]+', part) for part in parts)):
            raise ValueError('Unexpected run directory identity')
        return checked_path(self.root / 'runs', Path(*parts))

    def environment(self, checkout, gpu=None):
        env = dict(os.environ, PYTHONPATH=str(checkout), PYTHONDONTWRITEBYTECODE='1')
        # Source the already validated installation's environment without rewriting the worktree.
        raw = subprocess.check_output(['bash', '-c', 'source "$1"; env -0', 'env',
                                       str(self.repository / 'environments/env.sh')], env=env)
        env = dict(item.decode().split('=', 1) for item in raw.split(b'\0') if item)
        env.update(HERGF_ROOT=str(checkout), PYTHONPATH=str(checkout))
        env['CUDA_VISIBLE_DEVICES'] = '' if gpu is None else str(gpu)
        return env

    def validate_job(self, spec, config_path):
        checkout = self.checkout(spec['exp'])
        if not checkout.is_dir() or self.git(checkout, 'rev-parse', 'HEAD') != spec['commit']:
            raise ValueError('Run commit differs from the family checkout HEAD')
        if self.git(checkout, 'status', '--porcelain'):
            raise ValueError('Family checkout has uncommitted changes')
        self.git(checkout, 'merge-base', '--is-ancestor', spec['baseline'], spec['commit'])
        verification = subprocess.run([self.args.python, '-B', '-c',
            'import json,hergf,sys; from hergf.config import resolve_config; '
            'c=resolve_config(sys.argv[1]); print(json.dumps({"source":hergf.__file__,"config":c.to_dict()}))',
            str(config_path)], cwd=checkout, env=self.environment(checkout), text=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if verification.returncode:
            raise ValueError(verification.stderr.strip()[-1200:])
        resolved = json.loads(verification.stdout)
        if Path(resolved['source']).resolve().parent != checkout / 'hergf':
            raise ValueError('HER-GF was imported from a different checkout')
        data = Path(resolved['config']['data']['root'])
        if (data != Path(spec.get('scene_root', str(data))) or resolved['config']['seed'] != spec.get('seed', 0) or
                digest(data / 'poses_bounds.npy') != spec['input']['poses_sha256'] or
                digest(data / resolved['config']['data']['point_cloud']) != spec['input']['point_cloud_sha256']):
            raise ValueError('Data identity is different from the batch binding')
        if spec.get('deployment'):
            self.deploy_input(spec)
        return resolved['config']

    def reserve_output(self, task, spec, output):
        config = task / 'config.yaml'
        write_config(config, spec['config'])
        resolved = self.validate_job(spec, config)
        write_config(config, resolved)
        output.mkdir(parents=True, exist_ok=True)
        stamp = output / 'run_manifest.json'
        if stamp.exists() and read(stamp)['lease'] != spec['lease']:
            raise ValueError('Run directory belongs to another lease')
        if not stamp.exists():
            if any(output.iterdir()):
                raise ValueError('Run directory contains unattributed files')
            details = {k: spec[k] for k in ('batch', 'exp', 'node', 'lease', 'comparison',
                                           'commit', 'attempt', 'input', 'relative', 'source_remote')}
            details['gpu'] = spec.get('gpu', 0)
            details['config_sha256'] = digest(config)
            atomic(stamp, details)
        shutil.copyfile(config, output / 'config.yaml')

    def events(self, task, after=0):
        return [read(event) for event in sorted(task.glob('event-*.json')) if int(event.stem[6:]) > after]

    def event(self, task, kind, **extra):
        sequence = 1 + max((int(event.stem[6:]) for event in task.glob('event-*.json')), default=0)
        atomic(task / 'event-{:06d}.json'.format(sequence),
               dict(kind=kind, seq=sequence, lease=task.name, **extra))

    def lookup(self, lease, after=0):
        task = self.task(lease)
        if not (task / 'spec.json').is_file():
            return {'status': 'not_started', 'events': []}
        records = self.events(task)
        events = [event for event in records if event['seq'] > after]
        latest = next((entry for entry in reversed(records)
                       if entry['kind'] not in ('sealed', 'released')), None)
        terminal = latest and latest['kind'] in ('finished', 'failed', 'evaluation_needed')
        active = task / 'active.json'
        if active.exists():
            proc = read(active)
            if identity(proc['pid']) == proc['start'] and not (terminal and latest['seq'] >= proc.get('since', 0)):
                return {'status': 'running', 'process': proc, 'events': events}
            if latest and latest['seq'] < proc.get('since', 0):
                return {'status': 'unknown', 'events': events}
        if terminal:
            return {'status': latest['kind'], 'events': events}
        return {'status': 'unknown' if records else 'not_started', 'events': events}

    def start(self, spec):
        if spec['node'] != self.args.node:
            raise ValueError('Lease belongs to a different host')
        retry = spec.pop('retry_evaluation', False)
        lease = spec['lease']
        task = self.task(lease)
        task.mkdir(parents=True, exist_ok=True)
        with lock(task / 'dispatch.lock'):
            pinned = task / 'spec.json'
            if pinned.exists() and read(pinned) != spec:
                raise ValueError('Lease is already bound to a different request')
            existing = self.lookup(lease)
            if existing['status'] == 'running' or (
                    existing['status'] in ('finished', 'failed', 'evaluation_needed') and not retry):
                return existing
            if retry and existing['status'] != 'evaluation_needed':
                raise ValueError('Evaluation is not eligible for recovery')
            if existing['status'] == 'unknown':
                return existing
            if not pinned.is_file():
                atomic(pinned, spec)
            output = self.output(spec)
            self.reserve_output(task, spec, output)
            self.gpu_lock.parent.mkdir(parents=True, exist_ok=True)
            with lock(self.gpu_lock, False) as gpu:
                if not self.inventory()['gpu_idle']:
                    raise ValueError('Exactly one idle GPU is required')
                gate, release = os.pipe()
                try:
                    cmd = [sys.executable, '-B', str(Path(__file__).resolve()),
                           '--root', str(self.root), '--node', self.args.node,
                           '--repository', str(self.repository), '--python', self.args.python,
                           '--outbox', str(self.outbox),
                           *(['--shared-gpu-lock'] if self.shared_gpu_lock else []),
                           'supervise', canonical({'lease': lease, 'retry': retry,
                                                    'gpu_fd': gpu.fileno(), 'gate_fd': gate})]
                    child = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                             stderr=subprocess.DEVNULL, start_new_session=True,
                                             pass_fds=(gpu.fileno(), gate))
                    start = identity(child.pid)
                    if not start:
                        raise RuntimeError('Supervisor exited before publishing identity')
                    atomic(task / 'active.json', {'pid': child.pid, 'start': start,
                                                   'since': len(self.events(task)) + 1})
                finally:
                    os.close(gate)
                    os.close(release)
        return self.lookup(lease)

    def stage(self, task, stage, argv, checkout, env):
        stderr = task / 'stage.stderr'
        start = time.monotonic()
        with stderr.open('wb') as stream:
            status = subprocess.run([self.args.python, '-B', *argv], cwd=checkout, env=env,
                                    stdout=subprocess.DEVNULL, stderr=stream, check=False, pass_fds=(self.compute_lock,))
        if status.returncode:
            with stderr.open('rb') as stream:
                stream.seek(max(0, stderr.stat().st_size - 2500))
                message = stream.read().decode('utf-8', 'replace').strip()
            stderr.unlink(missing_ok=True)
            raise StageError(stage, message or 'HER-GF process exited with an error', status.returncode)
        stderr.unlink(missing_ok=True)
        self.event(task, 'stage', stage=stage, wall_seconds=time.monotonic() - start, returncode=0)

    def checkpoint(self, output, name, sha256=None):
        if not name or name != Path(name).name or name in ('.', '..'):
            raise ValueError('Checkpoint must belong to the run')
        for directory in ('checkpoints', ''):
            checkpoint = checked_path(output, Path(directory) / name)
            if checkpoint.is_file() and (sha256 is None or digest(checkpoint) == sha256):
                return checkpoint
        raise ValueError('Run checkpoint is missing or its digest differs')

    def selected(self, output):
        ref = read(output / 'summary.json')['best_ref']
        if not ref:
            raise ValueError('Run has no selected checkpoint')
        return self.checkpoint(output, ref['file'], ref['sha256'])

    @staticmethod
    def control_events(path):
        with path.open(encoding='utf-8') as stream:
            return [row for row in map(json.loads, stream) if row['event'] == 'control_end']

    def preserve_reference_recovery(self, output, spec):
        """Keep the committed prefix of a recovered B0 without changing either raw event stream."""
        from hergf.persistence.files import retain_file
        import torch

        parent_lease = spec['resume_lease']
        parent_spec = read(self.task(parent_lease) / 'spec.json')
        parent = self.output(parent_spec)
        terminal = self.lookup(parent_lease)
        if (terminal['status'] != 'failed' or not any(row['kind'] == 'failed' and row.get('stage') == 'train'
                                                     for row in terminal['events']) or
                parent_spec['comparison'] != spec['comparison'] or parent_spec['relative'] != spec['resume_relative'] or
                parent_spec['input'] != spec['input'] or parent_spec['config'] != spec['config'] or
                parent_spec['commit'] != spec['commit'] or read(parent / 'run_manifest.json')['lease'] != parent_lease):
            raise ValueError('B0 recovery must continue its own failed training attempt and fixed inputs')

        def checkpoint_facts(path):
            payload = torch.load(path, map_location='cpu')
            if (payload['kind'] != 'resume' or payload['config'] != spec['config'] or
                    payload['manifest_hash'] != spec['input']['observation_digest']):
                raise ValueError('B0 recovery checkpoint differs from the fixed inputs')
            return payload['model']['clock']['step'], payload['control']['q'], payload['best_ref']

        checkpoint = self.checkpoint(parent, 'latest.pt')
        boundary, committed, best = checkpoint_facts(checkpoint)
        parent_events = self.control_events(parent / 'events.jsonl')
        prefix = [row for row in parent_events if row['step'] <= boundary]
        suffix = self.control_events(output / 'events.jsonl')
        cycles = prefix + suffix
        replay = checked_path(parent / 'replay', Path('resume-003500.pt'))
        step, _, replay_best = checkpoint_facts(replay)
        if (step != 3500 or not 3500 <= boundary < 20000 or committed != len(prefix) or
                any(row['step'] <= boundary for row in suffix) or
                [(row['q'], row['step']) for row in cycles] != [(q, 3000 + 750 * q) for q in range(1, 23)]):
            raise ValueError('Recovery checkpoints or committed B0 control events are incomplete')

        recovery = output / 'recovery'
        retain_file(checkpoint, recovery / 'latest.pt')
        retain_file(self.checkpoint(parent, best['file'], best['sha256']), recovery / best['file'])
        retain_file(parent / 'events.jsonl', recovery / 'source-events.jsonl')
        retain_file(replay, output / 'replay' / replay.name)
        retained_best = checked_path(parent / 'replay', Path(replay_best['file']))
        if digest(retained_best) != replay_best['sha256']:
            raise ValueError('Inherited 3500-step best checkpoint differs from its recorded digest')
        retain_file(retained_best, output / 'replay' / retained_best.name)
        write_text(recovery / 'control-events.jsonl', ''.join(canonical(row) + '\n' for row in cycles))
        atomic(recovery / 'lineage.json', {'source_lease': parent_lease, 'source_run': parent_spec['relative'],
               'source_failure': next(row for row in terminal['events'] if row['kind'] == 'failed'),
               'resume_step': boundary, 'resume_checkpoint_sha256': digest(checkpoint), 'parent_best': best,
               'prefix_control_rounds': committed, 'inherited_replay': {'step': step, 'file': replay.name,
               'sha256': digest(replay), 'best_ref': replay_best}})

    def artifacts(self, request):
        lease = request['lease']
        if self.lookup(lease)['status'] != 'finished':
            raise ValueError('Only a finished run can supply shared artifacts')
        spec = read(self.task(lease) / 'spec.json')
        output = self.output(spec)
        if read(output / 'run_manifest.json')['lease'] != lease:
            raise ValueError('Artifact run does not match the source lease')
        sealed = read(self.task(lease) / 'package.json')
        checksums = output / 'SHA256SUMS'
        if digest(checksums) != sealed['members_sha256']:
            raise ValueError('Run checksum manifest differs from the sealed archive')
        members = {path: sha for sha, path in (line.split('  ', 1)
                   for line in checksums.read_text(encoding='utf-8').splitlines())}

        def fact(path):
            sha = digest(path)
            if members.get(path.relative_to(output).as_posix()) != sha:
                raise ValueError(f'Artifact differs from the sealed archive: {path.name}')
            return {'path': str(path), 'size': path.stat().st_size, 'sha256': sha}

        if not request.get('reference'):
            return {name: fact(checked_path(output, Path(relative))) for name, relative in request['paths'].items()}
        names = {'b0-summary': 'summary.json', 'b0-model': 'models/selected.pt',
                 'b0-control-counts': 'events.jsonl', 'b0-evaluation': 'evaluation/test-selected.json',
                 'b0-benchmark': 'evaluation/benchmark-selected.json'}
        if spec.get('resume_source_commit'):
            names.update({'b0-recovery': 'recovery/lineage.json', 'b0-control-counts': 'recovery/control-events.jsonl'})
        result = {name: fact(checked_path(output, Path(path))) for name, path in names.items()}
        summary = read(output / 'summary.json')
        expected = {3500, 20000}
        replay = {entry['step']: entry for entry in summary['replay']}
        if 'b0-recovery' in result:
            inherited = read(output / names['b0-recovery'])['inherited_replay']
            replay[inherited['step']] = inherited
        if not expected <= replay.keys() or summary['control_cycles'] != 22:
            raise ValueError('B0 is missing planned replay or control boundaries')
        result['b0-selected-resume'] = {**fact(self.selected(output)), 'step': summary['best_ref']['step']}
        cycles = [(row['q'], row['step']) for row in self.control_events(output / names['b0-control-counts'])
                  if isinstance(row.get('render_counts'), dict)]
        if cycles != [(q, 3000 + 750 * q) for q in range(1, 23)]:
            raise ValueError('B0 control render counters are incomplete')
        for step in sorted(expected):
            entry = replay[step]
            checkpoint = checked_path(output / 'replay', Path(entry['file']))
            ref = entry['best_ref']
            best = fact(checked_path(output / 'replay', Path(ref['file'])))
            if best['sha256'] != ref['sha256']:
                raise ValueError(f'B0 replay best reference differs at step {step}')
            result[f'b0-resume-{step}'] = {**fact(checkpoint), 'step': step, 'best': best}
        return result

    def deploy_input(self, spec):
        source = Path(spec['deployment']['model'])
        disk = self.repository.parent
        source = checked_path(disk, source.relative_to(disk))
        if not source.is_file() or digest(source) != spec['deployment']['sha256']:
            raise ValueError('Fixed deployment input is missing or has different bytes')
        return source

    def evaluate(self, task, spec, output, checkout, env):
        deployment = spec.get('deployment')
        checkpoint = None if deployment else self.selected(output)
        model = output / 'models' / 'selected.pt'
        result = output / 'evaluation' / 'test-selected.json'
        model.parent.mkdir(exist_ok=True)
        result.parent.mkdir(exist_ok=True)
        pending_model = model.with_name('.selected.partial.pt')
        pending_result = result.with_name('.test-selected.partial.json')
        if not model.is_file():
            if deployment:
                shutil.copyfile(self.deploy_input(spec), pending_model)
            else:
                self.stage(task, 'export', ['-m', 'hergf', 'export', '--resume', str(checkpoint),
                                           '--output', str(pending_model)], checkout, env)
            pending_model.replace(model)
        if not result.is_file():
            self.stage(task, 'evaluate', ['-m', 'hergf', 'evaluate', '--model', str(model), '--data-root',
                       spec['config']['data']['root'], '--split', 'test', '--output', str(pending_result)],
                       checkout, env)
            read(pending_result)
            pending_result.replace(result)
        paths = {'summary': str(output / 'summary.json'), 'model': str(model), 'evaluation': str(result)}
        if deployment or spec.get('runtime_benchmark'):
            benchmark = result.with_name('benchmark-selected.json')
            pending = result.with_name('.benchmark-selected.partial.json')
            if not benchmark.is_file():
                self.stage(task, 'benchmark', ['-m', 'hergf', 'benchmark', '--model', str(model),
                                               '--output', str(pending)], checkout, env)
                read(pending)
                pending.replace(benchmark)
            paths['benchmark'] = str(benchmark)
        return paths

    def supervise(self, request):
        task = self.task(request['lease'])
        # The dispatch owner publishes the PID before the detached process may write results.
        os.read(request['gate_fd'], 1)
        os.close(request['gate_fd'])
        active = task / 'active.json'
        process = read(active) if active.exists() else {}
        if (process.get('pid'), process.get('start')) != (os.getpid(), identity(os.getpid())):
            return {}
        spec = read(task / 'spec.json')
        output = self.output(spec)
        checkout = self.checkout(spec['exp'])
        resumed = request['retry']
        trained = resumed
        self.compute_lock = request['gpu_fd']
        self.event(task, 'started', process=read(active), commit=spec['commit'], output=str(output),
                   evaluation_only=resumed)
        code = 0
        try:
            env = self.environment(checkout, 0)
            if spec.get('deployment'):
                trained = True
                atomic(output / 'summary.json', {'deployment': spec['deployment']})
            if not resumed and not spec.get('deployment'):
                argv = ['-m', 'hergf', 'train', '--config', str(task / 'config.yaml'), '--output', str(output)]
                if spec.get('stop_after') is not None:
                    argv.extend(['--stop-after', str(spec['stop_after'])])
                for step in spec.get('save_steps', []):
                    argv.extend(['--save-step', str(step)])
                if spec.get('resume_relative'):
                    previous = checked_path(self.root / 'runs', Path(spec['resume_relative']))
                    if read(previous / 'run_manifest.json')['input'] != spec['input']:
                        raise StageError('resume', 'Completed resume checkpoint has different inputs')
                    try:
                        checkpoint = self.checkpoint(previous, 'latest.pt')
                    except ValueError as error:
                        raise StageError('resume', str(error)) from error
                    argv.extend(['--resume', str(checkpoint)])
                self.stage(task, 'train', argv, checkout, env)
                trained = True
            if spec.get('local_only'):
                summary = output / 'summary.json'
                read(summary)
                details = {'summary': str(summary), 'scope': 'local_window'}
            else:
                details = self.evaluate(task, spec, output, checkout, env)
            outcome = 'finished'
        except (OSError, ValueError, KeyError, StageError, subprocess.SubprocessError) as exc:
            outcome = 'evaluation_needed' if trained else 'failed'
            details = {'stage': getattr(exc, 'stage', 'evaluate' if trained else 'train'),
                       'reason': str(exc)[-2500:], 'output': str(output)}
            code = getattr(exc, 'returncode', 1)
        finally:
            os.close(request['gpu_fd'])
        self.event(task, outcome, returncode=code, **details)
        return {}

    def reconcile(self, request):
        lease, after = request['lease'], request.get('after', 0)
        result = self.lookup(lease, after)
        if result['status'] != 'unknown':
            return result
        task = self.task(lease)
        try:
            with lock(task / 'dispatch.lock'), lock(self.gpu_lock, False):
                result = self.lookup(lease, after)
                if result['status'] != 'unknown' or self.apps():
                    return result
                spec = read(task / 'spec.json')
                events = self.events(task)
                trained = spec.get('deployment') or any(
                    e.get('stage') == 'train' and e['kind'] == 'stage' for e in events)
                if trained and spec.get('local_only'):
                    summary = self.output(spec) / 'summary.json'
                    read(summary)
                    self.event(task, 'finished', summary=str(summary), scope='local_window', returncode=0)
                else:
                    self.event(task, 'evaluation_needed' if trained else 'failed', returncode=1,
                               reason='Supervisor exited without publishing a terminal event',
                               stage='evaluate' if trained else 'train', output=str(self.output(spec)))
        except BlockingIOError:
            return result
        return self.lookup(lease, after)

    def wait(self, request):
        lease, after = request['lease'], request.get('after', 0)
        task = self.task(lease)
        if not task.exists():
            return self.lookup(lease, after)
        libc = ctypes.CDLL('libc.so.6', use_errno=True)
        fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if fd < 0:
            raise OSError(ctypes.get_errno(), 'Cannot subscribe to runner events')
        try:
            if libc.inotify_add_watch(fd, os.fsencode(task), 0x80) < 0:
                raise OSError(ctypes.get_errno(), 'Cannot watch task directory')
            deadline = time.monotonic() + min(45, max(0, request.get('seconds', 40)))
            while True:
                result = self.lookup(lease, after)
                if result['events'] or result['status'] != 'running':
                    return result
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
                    return result
                os.read(fd, 65536)
        finally:
            os.close(fd)

    def seal(self, request):
        lease = request['lease']
        task = self.task(lease)
        spec = read(task / 'spec.json')
        output = self.output(spec)
        if self.lookup(lease)['status'] != 'finished':
            raise ValueError('Only a completed run can be sealed')
        marker = task / 'package.json'
        with lock(task / 'archive.lock'):
            if marker.exists():
                return read(marker)
            name = '{}-{}-{}.tar'.format(spec['batch'], spec['exp'], output.name)
            package = checked_path(self.outbox, name)
            pending = task / 'package_pending.json'
            temp = package.with_name('.' + package.name + '.partial')
            if pending.exists():
                result = read(pending)
                if not package.exists() and temp.is_file() and digest(temp) == result['sha256']:
                    temp.replace(package)
                if package.is_file() and digest(package) == result['sha256']:
                    atomic(marker, result)
                    pending.unlink()
                    self.event(task, 'sealed', **result)
                    return result
                raise ValueError('Pending package differs from its sealed identity')
            if package.exists():
                raise ValueError('Outbox path exists without a receipt identity')
            if request.get('reference') and spec.get('resume_source_commit'):
                self.preserve_reference_recovery(output, spec)
            self.write_provenance(output, spec)
            files = sorted(p for p in output.rglob('*') if p.is_file() and p.name != 'SHA256SUMS')
            if any(p != p.resolve() for p in files):
                raise ValueError('Run output contains symlinked artifacts')
            modern = spec.get('archive_mode') == 'drive'
            cleanup = None
            if modern:
                keep, discard = self.archive_selection(output, spec, files)
                cleanup = task / 'cleanup.json'
                atomic(cleanup, {path.relative_to(output).as_posix(): digest(path) for path in discard})
                files = keep
            checksum = output / 'SHA256SUMS'
            checksum.write_text(''.join('{}  {}\n'.format(digest(p), p.relative_to(output).as_posix())
                                        for p in files), encoding='utf-8')
            members_digest = digest(checksum) if modern else None
            extra = sum(path.stat().st_size + 2048 for path in (*files, checksum)) + 10240
            if shutil.disk_usage(self.outbox).free < max(spec['package_bytes'], extra):
                raise ValueError('Outbox has insufficient package headroom')
            try:
                with tarfile.open(temp, 'w') as stream:
                    for path in (*files, checksum):
                        stream.add(path, arcname=path.relative_to(output).as_posix(), recursive=False)
                size, checksum = temp.stat().st_size, digest(temp)
                result = {'source': str(package), 'relative': spec['relative'], 'size': size,
                          'sha256': checksum, 'name': name}
                if modern:
                    result.update(drive_relative=spec['batch'], cleanup_sha256=digest(cleanup),
                                  members_sha256=members_digest)
                # The verified identity is persisted before publication. A retry can promote the same temp.
                atomic(task / 'package_pending.json', result)
                temp.replace(package)
                atomic(marker, result)
                (task / 'package_pending.json').unlink(missing_ok=True)
                self.event(task, 'sealed', **result)
                return result
            finally:
                if not pending.exists():
                    temp.unlink(missing_ok=True)

    def archive_selection(self, output, spec, files):
        protected = set()
        if not spec.get('local_only') and not (output / 'models' / 'selected.pt').is_file():
            raise ValueError('Selected deployment model is missing')
        if not spec.get('deployment'):
            protected.add(self.checkpoint(output, 'latest.pt'))
            summary = read(output / 'summary.json')
            if summary.get('best_ref'):
                protected.add(self.selected(output))
            elif not spec.get('local_only'):
                raise ValueError('No recorded best checkpoint')
            for replay in summary.get('replay_checkpoints', summary.get('replay', [])):
                checkpoint = checked_path(output / 'replay', Path(replay['file']))
                if not checkpoint.is_file():
                    raise ValueError('Recorded replay checkpoint is missing')
                if ref := replay.get('best_ref'):
                    best = checked_path(checkpoint.parent, Path(ref['file']))
                    if not best.is_file() or digest(best) != ref['sha256']:
                        raise ValueError('Replay best reference is missing or altered')
        discard = [path for path in files if path.parent in (output, output / 'checkpoints')
                   and re.fullmatch(r'(best|resume)-\d+\.pt', path.name) and path not in protected]
        return [path for path in files if path not in discard], discard

    def release(self, request):
        lease = request['lease']
        task = self.task(lease)
        receipt = request['receipt']
        spec = read(task / 'spec.json')
        package = read(task / 'package.json')
        output = self.output(spec)
        state_root = (Path.home() / '.local/state').resolve()
        transfer_state = Path(request.get('transfer_state', str(state_root / 'research-transfer')))
        if not transfer_state.is_absolute() or transfer_state.resolve().parent != state_root:
            raise ValueError('Unexpected source transfer queue directory')
        queue = transfer_state.resolve() / 'queue.sqlite3'
        modern = spec.get('archive_mode') == 'drive'
        with closing(sqlite3.connect(queue.as_uri() + '?mode=ro', uri=True)) as db:
            record = db.execute('SELECT stage,job FROM jobs WHERE id=?', (receipt['id'],)).fetchone()
            verified = db.execute('SELECT value FROM state WHERE key=?',
                                  ('readback:' + receipt['id'],)).fetchone() if modern else None
        if (receipt['stage'] != 'done' or not receipt['drive_folder'] or
                (not modern and not receipt.get('local_file')) or
                not record or record[0] != 'received'):
            raise ValueError('The source transfer queue has no completed acknowledgement')
        job = json.loads(record[1])
        relative = package.get('drive_relative', package['relative'])
        if (job['source'] != package['source'] or job['relative'] != relative or
                receipt['relative'] != package['relative'] or
                any(job[k] != receipt[k] for k in ('instance', 'sha256', 'size')) or
                any(job[k] != package[k] for k in ('name', 'sha256', 'size'))):
            raise ValueError('Cloud receipt refers to different package content')
        if modern and (job.get('mode') != 'drive' or receipt.get('drive_relative') != relative or
                receipt.get('name') != package['name'] or not verified or
                json.loads(verified[0]) != {key: package[key] for key in ('sha256', 'size')}):
            raise ValueError('The source did not verify the netdisk copy')
        with lock(task / 'archive.lock'):
            if read(output / 'run_manifest.json')['lease'] != lease:
                raise ValueError('Run manifest belongs to another lease')
            marker = task / 'released.json'
            if marker.exists():
                return read(marker)
            manifest_path = output / 'SHA256SUMS'
            if modern and digest(manifest_path) != package['members_sha256']:
                raise ValueError('Packaged member list changed after sealing')
            manifest = manifest_path.read_text(encoding='utf-8')
            retained = {'run_manifest.json', 'git_commit.txt'}
            candidates = []
            entries = dict(reversed(line.split('  ', 1)) for line in manifest.splitlines())
            if modern:
                cleanup = task / 'cleanup.json'
                if digest(cleanup) != package['cleanup_sha256']:
                    raise ValueError('The source cleanup list changed after sealing')
                entries.update(read(cleanup))
                tar_path = checked_path(self.outbox, Path(package['name']))
                if tar_path.exists() and (not tar_path.is_file() or digest(tar_path) != package['sha256']):
                    raise ValueError('The sealed outbox file changed before release')
            for relative, fingerprint in entries.items():
                path = checked_path(output, PurePosixPath(relative))
                if relative in retained or not path.exists():
                    continue
                if not path.is_file() or digest(path) != fingerprint:
                    raise ValueError('A listed run file changed after the package was sealed')
                candidates.append(path)
            for path in candidates:
                path.unlink()
            if modern:
                tar_path.unlink(missing_ok=True)
            result = {'relative': spec['relative'], 'receipt': receipt['id'], 'released': True}
            atomic(marker, result)
            self.event(task, 'released', **result)
            return result

    def write_provenance(self, output, spec):
        checkout = self.checkout(spec['exp'])
        manifest = output / 'git_commit.txt'
        manifest.write_text('repository={}\ncommit={}\ncheckout_state=clean_at_launch\n'.format(
                            spec['source_remote'], spec['commit']), encoding='utf-8')
        bundle = output / 'source.bundle'
        if bundle.is_file() or spec['commit'] == spec['baseline']:
            return
        temporary_ref = 'refs/hergf-archive/' + spec['lease']
        self.git(checkout, 'update-ref', temporary_ref, spec['commit'])
        staging = bundle.with_name('.source.partial.bundle')
        try:
            self.git(checkout, 'bundle', 'create', str(staging), temporary_ref, '^' + spec['baseline'])
            staging.replace(bundle)
        finally:
            staging.unlink(missing_ok=True)
            self.git(checkout, 'update-ref', '-d', temporary_ref)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--root', type=Path, required=True)
    p.add_argument('--node', required=True)
    p.add_argument('--repository', type=Path, required=True)
    p.add_argument('--python', required=True)
    p.add_argument('--outbox', type=Path, required=True)
    p.add_argument('--gpu', type=int)
    p.add_argument('--shared-gpu-lock', action='store_true')
    p.add_argument('operation', choices=('probe', 'preflight', 'provision', 'verify', 'start',
                   'lookup', 'reconcile', 'wait', 'artifacts', 'seal', 'release', 'supervise'))
    p.add_argument('request')
    args = p.parse_args()
    runner = Runner(args)
    request = json.loads(args.request)
    if args.operation == 'supervise':
        runner.supervise(request)
        return
    try:
        if args.operation == 'probe':
            result = runner.inventory()
        elif args.operation == 'verify':
            from tempfile import TemporaryDirectory
            with TemporaryDirectory(prefix='hergf-config-') as folder:
                path = Path(folder) / 'config.yaml'
                write_config(path, request['config'])
                result = {'config': runner.validate_job(request, path)}
        elif args.operation == 'lookup':
            result = runner.lookup(request['lease'], request.get('after', 0))
        else:
            result = getattr(runner, args.operation)(request)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
        result = {'error': str(exc)[-2500:]}
    print('HERGF_RUNNER ' + canonical(result))


if __name__ == '__main__':
    main()
