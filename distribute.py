"""Distribute committed SciOrchestrator files to the controller or a cloud host."""

import argparse
import base64
import gzip
import io
from pathlib import Path
import re
import subprocess
import sys
import tarfile
from tempfile import NamedTemporaryFile


ROOT = Path(__file__).resolve().parent
CLOUD = (
    'tools/harness/runner.py',
    'tools/harness/job_runner.py',
    'tools/research-transfer/cloud.py',
    'tools/research-transfer/ssh_entry.py',
    'tools/research-transfer/transfer.py',
    'tools/research-transfer/transfer_core.py',
)
CONTROL = ('.codex', 'cur_exp_guidance/harness', 'tools/harness', 'tools/research-transfer', 'tools/codex-notify')
REVISION = '.sci-orchestrator-revision'


def git(*args):
    return subprocess.check_output(
        ['git', '-c', f'safe.directory={ROOT.as_posix()}', '-C', str(ROOT), *args])


def committed(paths):
    revision = git('rev-parse', 'HEAD').strip()
    with tarfile.open(fileobj=io.BytesIO(git('archive', '--format=tar', revision.decode(), '--', *paths))) as tar:
        files = {member.name: tar.extractfile(member).read() for member in tar if member.isfile()}
    return {**files, REVISION: revision + b'\n'}


def cloud_bundle(files):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode='w') as tar:
        for name, data in sorted(files.items()):
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return base64.b64encode(gzip.compress(stream.getvalue(), mtime=0))


def read_cloud_bundle(stream):
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(base64.b64decode(stream.strip(), validate=True)))) as tar:
        files = {}
        for member in tar:
            if member.name not in (*CLOUD, REVISION) or member.name in files or not member.isfile():
                raise ValueError(f'Unexpected bundle member: {member.name}')
            files[member.name] = tar.extractfile(member).read()
    if set(files) != {*CLOUD, REVISION} or not re.fullmatch(rb'[0-9a-f]{40}\n', files[REVISION]):
        raise ValueError('Cloud bundle has incomplete files or an invalid revision')
    return files


def install(directory, files, check):
    directory = directory.resolve()
    if directory == directory.parent or directory == ROOT and (ROOT / '.git').exists():
        raise ValueError('Specify the distribution directory, outside the source repository')
    changed = []
    for relative, data in files.items():
        target = directory / relative
        if directory not in target.parents or target.resolve() != target:
            raise ValueError(f'Distribution target uses a symlink or escapes the directory: {relative}')
        if target.is_file() and target.read_bytes() == data:
            continue
        changed.append(relative)
        if check:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=target.parent, delete=False) as handle:
            staged = Path(handle.name)
            try:
                handle.write(data)
                handle.close()
                staged.replace(target)
            finally:
                staged.unlink(missing_ok=True)
    if check and changed:
        raise ValueError('Distribution differs: ' + ', '.join(changed))
    print(f'{directory}: {len(files) - 1} files, revision {files[REVISION].decode().strip()}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', choices=('research', 'cloud', 'cloud-bundle', 'install-cloud'))
    parser.add_argument('--to', type=Path)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    try:
        if args.profile == 'cloud-bundle':
            print(cloud_bundle(committed(CLOUD)).decode('ascii'))
            return
        if not args.to:
            parser.error('--to is required for installation or verification')
        files = (read_cloud_bundle(sys.stdin.buffer.read()) if args.profile == 'install-cloud'
                 else committed(CONTROL if args.profile == 'research' else CLOUD))
        install(args.to, files, args.check)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
