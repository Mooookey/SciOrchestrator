"""Linux supervisor for explicit argv stages and attempt-scoped artifacts."""

import argparse
from contextlib import contextmanager
import ctypes
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import select
import shutil
import socket
import sqlite3
import subprocess
import sys
import tarfile
from tempfile import NamedTemporaryFile


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def atomic(path, value):
    with NamedTemporaryFile(mode='w', dir=path.parent, encoding='utf-8', delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(value, stream, ensure_ascii=True, sort_keys=True)
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def digest(path):
    sha256 = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            sha256.update(block)
    return sha256.hexdigest()


@contextmanager
def lock(path, blocking=True):
    with path.open('a+b') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        yield stream.fileno()


def identity(pid):
    try:
        stat = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        if stat[0] == 'Z':
            return None
        return [Path('/proc/sys/kernel/random/boot_id').read_text().strip(), stat[19]]
    except FileNotFoundError:
        return None


def below(root, relative):
    result = (root / relative).resolve()
    if root not in result.parents:
        raise ValueError(f'Path is outside the attempt: {relative}')
    return result


class Runner:
    def __init__(self, root):
        self.root = Path(root).resolve()

    def task(self, lease):
        if not re.fullmatch('[a-f0-9]{32}', lease):
            raise ValueError('Invalid lease')
        return self.root / 'jobs' / lease

    def probe(self, request):
        base = next(p for p in (self.root, *self.root.parents) if p.is_dir())
        result = {'host': socket.gethostname(), 'sampled_at': datetime.now(timezone.utc).isoformat(),
                  'free_bytes': shutil.disk_usage(base).free, 'gpu_count': 0}
        if request.get('outbox'):
            outbox = Path(request['outbox'])
            if outbox.is_dir():
                result['free_bytes'] = min(result['free_bytes'], shutil.disk_usage(outbox).free)
        if not shutil.which('nvidia-smi'):
            return result
        gpu = subprocess.run(['nvidia-smi', '--query-gpu=uuid,name,memory.total,memory.free',
                              '--format=csv,noheader,nounits'], capture_output=True, text=True, timeout=10)
        if gpu.returncode:
            return {**result, 'gpu_error': gpu.stderr.strip()}
        rows = gpu.stdout.strip().splitlines()
        result['gpu_count'] = len(rows)
        if len(rows) != 1:
            return result
        uuid, model, total, free = map(str.strip, rows[0].split(','))
        processes = subprocess.run(['nvidia-smi', '--query-compute-apps=pid', '--format=csv,noheader,nounits'],
                                   capture_output=True, text=True, timeout=10)
        pids = processes.stdout.split()
        return {**result, 'gpu_uuid': uuid, 'gpu_model': model,
                'total_mib': int(total) if total.isdecimal() else None,
                'free_mib': int(free) if free.isdecimal() else None,
                'compute_pids': [int(pid) for pid in pids] if not processes.returncode and
                all(pid.isdecimal() for pid in pids) else None}

    @staticmethod
    def events(task, after=0):
        return [read(path) for path in sorted(task.glob('event-*.json')) if int(path.stem[6:]) > after]

    def event(self, task, kind, **fields):
        seq = max((int(path.stem[6:]) for path in task.glob('event-*.json')), default=0) + 1
        atomic(task / f'event-{seq:09}.json', {'lease': task.name, 'seq': seq, 'kind': kind, **fields})

    def lookup(self, request):
        task = self.task(request['lease'])
        records = self.events(task)
        latest = next((event for event in reversed(records) if event['kind'] in
                       ('started', 'finished', 'failed', 'cancelled')), {})
        active = read(task / 'active.json') if (task / 'active.json').exists() else {}
        status = 'not_started'
        if latest.get('kind') in ('finished', 'failed', 'cancelled') and latest['seq'] >= active.get('since', 0):
            status = latest['kind']
        elif active and identity(active['pid']) == active['identity']:
            status = 'running'
        elif active or latest:
            status = 'unknown'
        return {'status': status, 'events': [r for r in records if r['seq'] > request.get('after', 0)]}

    @staticmethod
    def fixed(request):
        return {key: request[key] for key in ('lease', 'batch', 'comparison', 'node', 'mode', 'gpu_uuid', 'job')}

    def start(self, request):
        task = self.task(request['lease'])
        task.mkdir(parents=True, exist_ok=True)
        retry = request.get('retry_seq')
        with lock(task / 'dispatch.lock'):
            current = self.lookup({'lease': task.name})
            spec = task / 'spec.json'
            if spec.exists() and read(spec) != self.fixed(request):
                raise ValueError('Lease belongs to a different recipe or device')
            last = current['events'][-1]['seq'] if current['events'] else 0
            if current['status'] != 'not_started' and not (current['status'] == 'failed' and retry == last):
                return current
            if retry is not None and current['status'] == 'not_started':
                raise ValueError('Retry requires a durable failed run')
            if not spec.exists():
                atomic(spec, self.fixed(request))
            with lock(self.root / 'launch.lock'), lock(task / 'execution.lock', False) as process_lock:
                facts = self.probe({})
                if facts.get('gpu_uuid') != request['gpu_uuid'] or type(facts.get('free_mib')) is not int or (
                        facts['free_mib'] < request['peak_mib']):
                    raise ValueError('GPU changed or insufficient free VRAM at launch')
                if request['mode'] == 'exclusive' and facts.get('compute_pids') != []:
                    raise ValueError('GPU is not drained')
                gate, release = os.pipe()
                try:
                    payload = {'lease': task.name, 'gate': gate, 'lock': process_lock, 'since': last + 1}
                    child = subprocess.Popen([sys.executable, '-B', __file__, '--root', str(self.root),
                                              'supervise', json.dumps(payload)], start_new_session=True,
                                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                             stderr=subprocess.DEVNULL, pass_fds=(gate, process_lock))
                    pid_identity = identity(child.pid)
                    if not pid_identity:
                        raise RuntimeError('Supervisor exited before publishing its identity')
                    atomic(task / 'active.json', {'pid': child.pid, 'identity': pid_identity, 'since': last + 1})
                finally:
                    os.close(gate)
                    os.close(release)
        return self.lookup({'lease': task.name})

    def supervise(self, request):
        os.read(request['gate'], 1)
        os.close(request['gate'])
        task = self.task(request['lease'])
        active = read(task / 'active.json') if (task / 'active.json').exists() else {}
        if (active.get('pid'), active.get('identity'), active.get('since')) != (
                os.getpid(), identity(os.getpid()), request['since']):
            return
        spec = read(task / 'spec.json')
        job = spec['job']
        output = task / 'output'
        output.mkdir(exist_ok=True)
        completed = {e['stage'] for e in self.events(task) if e['kind'] == 'stage'}
        self.event(task, 'started', output=str(output), gpu_uuid=spec['gpu_uuid'])
        stage = 'prepare'
        try:
            for item in job.get('inputs', []):
                if digest(Path(item['path'])) != item['sha256']:
                    raise ValueError(f"Input digest differs: {item['path']}")
            cwd = output
            if 'repository' in job:
                cwd = task / 'source'
                if not cwd.exists():
                    self.git(['-C', job['repository'], 'worktree', 'add', '--detach', str(cwd), job['commit']])
                if self.git(['-C', str(cwd), 'rev-parse', 'HEAD']) != job['commit']:
                    raise ValueError('Attempt checkout differs from the prepared commit')
            env = {**os.environ, **job.get('env', {}), 'HARNESS_OUTPUT': str(output),
                   'HARNESS_LEASE': task.name, 'CUDA_VISIBLE_DEVICES': spec['gpu_uuid']}
            for step in job['steps']:
                stage = step['name']
                if stage in completed:
                    continue
                substitutions = {'{output}': str(output), '{source}': str(cwd), '{lease}': task.name}
                argv = []
                for arg in step['argv']:
                    for key, value in substitutions.items():
                        arg = arg.replace(key, value)
                    argv.append(arg)
                log = task / f'{stage}.log'
                with log.open('ab') as stream:
                    child = subprocess.run(argv, cwd=cwd, env=env, stdout=stream,
                                           stderr=subprocess.STDOUT, pass_fds=(request['lock'],), check=False)
                if child.returncode:
                    self.event(task, 'failed', stage=stage, returncode=child.returncode, log=str(log))
                    return
                for path in step.get('outputs', []):
                    if not below(output, path).is_file():
                        raise ValueError(f'Expected output missing: {path}')
                self.event(task, 'stage', stage=stage)
            self.event(task, 'finished', output=str(output))
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
            self.event(task, 'failed', stage=stage, reason=str(error)[-2000:])
        finally:
            os.close(request['lock'])

    @staticmethod
    def git(args):
        return subprocess.check_output(['git', *args], text=True, stderr=subprocess.PIPE).strip()

    def reconcile(self, request):
        result = self.lookup(request)
        if result['status'] != 'unknown':
            return result
        task = self.task(request['lease'])
        with lock(task / 'dispatch.lock'):
            try:
                with lock(task / 'execution.lock', False):
                    if self.lookup(request)['status'] == 'unknown':
                        self.event(task, 'failed', reason='Supervisor exited before publishing a terminal event')
            except BlockingIOError:
                return result
        return self.lookup(request)

    def cancel(self, request):
        task = self.task(request['lease'])
        task.mkdir(parents=True, exist_ok=True)
        with lock(task / 'dispatch.lock'):
            current = self.lookup({'lease': task.name})
            status = current['status']
            if status == 'not_started' or (status == 'failed' and request.get('retry_seq') ==
                                           current['events'][-1]['seq']):
                self.event(task, 'cancelled')
            elif status != 'cancelled':
                raise ValueError('Only a never-started lease can be cancelled')
        return self.lookup(request)

    def wait(self, request):
        task = self.task(request['lease'])
        if not task.is_dir():
            return self.lookup(request)
        libc = ctypes.CDLL(None, use_errno=True)
        fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if fd < 0:
            raise OSError(ctypes.get_errno(), 'inotify_init1')
        try:
            if libc.inotify_add_watch(fd, os.fsencode(task), 0x80) < 0:
                raise OSError(ctypes.get_errno(), 'inotify_add_watch')
            result = self.lookup(request)
            if result['events'] or result['status'] not in ('running', 'unknown'):
                return result
            select.select([fd], [], [], request.get('seconds', 30))
            return self.lookup(request)
        finally:
            os.close(fd)

    def seal(self, request):
        task = self.task(request['lease'])
        if self.lookup(request)['status'] != 'finished':
            raise ValueError('Run has not finished')
        spec = read(task / 'spec.json')
        output = task / 'output'
        outbox = Path(request['outbox']).resolve()
        with lock(task / 'archive.lock'):
            state = task / 'package.json'
            if state.exists():
                return read(state)
            filenames = dict.fromkeys(spec['job'].get('artifacts', []))
            if not filenames:
                raise ValueError('The run has no configured artifacts')
            files = {name: digest(below(output, name)) for name in filenames}
            facts = {'lease': task.name, 'files': files, 'spec': spec}
            atomic(task / 'artifact-manifest.json', facts)
            target = outbox / f"{spec['batch']}-{spec['comparison']}-{task.name}.tar"
            with NamedTemporaryFile(dir=outbox, delete=False) as stream:
                staging = Path(stream.name)
                try:
                    stream.close()
                    with tarfile.open(staging, 'w') as tar:
                        tar.add(task / 'artifact-manifest.json', arcname='artifact-manifest.json', recursive=False)
                        for name in files:
                            tar.add(below(output, name), arcname='output/' + name, recursive=False)
                            if digest(below(output, name)) != files[name]:
                                raise ValueError(f'Artifact changed while sealing: {name}')
                    staging.replace(target)
                finally:
                    staging.unlink(missing_ok=True)
            result = {'name': target.name, 'source': str(target), 'size': target.stat().st_size,
                      'sha256': digest(target), 'relative': f"{spec['batch']}/{spec['comparison']}/{task.name}",
                      'drive_relative': spec['batch']}
            atomic(state, result)
            return result

    def release(self, request):
        task = self.task(request['lease'])
        receipt = request['receipt']
        package = read(task / 'package.json')
        with lock(task / 'archive.lock'):
            marker = task / 'released.json'
            if marker.exists():
                return read(marker)
            keys = ('name', 'size', 'sha256', 'relative', 'drive_relative')
            if receipt['stage'] != 'done' or not receipt.get('drive_folder') or any(
                    receipt[key] != package[key] for key in keys):
                raise ValueError('Receipt differs from the sealed package')
            queue = (Path(request['transfer_state']) / 'queue.sqlite3').resolve()
            with sqlite3.connect(queue.as_uri() + '?mode=ro', uri=True) as db:
                job = db.execute('SELECT stage,job FROM jobs WHERE id=?', (receipt['id'],)).fetchone()
                verified = db.execute('SELECT value FROM state WHERE key=?', ('readback:' + receipt['id'],)).fetchone()
            if not job or job[0] != 'received' or not verified or json.loads(verified[0]) != {
                    key: package[key] for key in ('size', 'sha256')}:
                raise ValueError('Source queue has no matching content verification')
            registered = json.loads(job[1])
            if any(registered[key] != package[key] for key in ('source', 'name', 'size', 'sha256')) or (
                    registered['relative'], registered['instance'], registered['mode']) != (
                    package['drive_relative'], receipt['instance'], 'drive'):
                raise ValueError('Source job differs from the sealed package')
            files = read(task / 'artifact-manifest.json')['files']
            for name, sha in files.items():
                path = below(task / 'output', name)
                if path.exists() and digest(path) != sha:
                    raise ValueError(f'Artifact changed after sealing: {name}')
            for name in files:
                below(task / 'output', name).unlink(missing_ok=True)
            Path(package['source']).unlink(missing_ok=True)
            result = {'lease': task.name, 'package': receipt['id'], 'released': True}
            atomic(marker, result)
            return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True)
    parser.add_argument('operation', choices=('probe', 'start', 'lookup', 'wait', 'cancel', 'reconcile',
                                               'seal', 'release', 'supervise'))
    parser.add_argument('request')
    args = parser.parse_args()
    runner = Runner(args.root)
    try:
        result = getattr(runner, args.operation)(json.loads(args.request))
    except (OSError, ValueError, RuntimeError, KeyError, sqlite3.Error, subprocess.SubprocessError) as exc:
        result = {'error': str(exc)[-2500:]}
    if args.operation != 'supervise':
        print('SCI_RUNNER ' + json.dumps(result, ensure_ascii=True))


if __name__ == '__main__':
    main()
