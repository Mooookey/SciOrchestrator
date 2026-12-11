"""Bind sealed runner packages to the existing ResearchTransfer coordinator."""

from contextlib import closing, contextmanager
import ctypes
from ctypes import wintypes
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import time

from errors import StateError


def transfer_modules():
    directory = Path(__file__).resolve().parents[1] / 'research-transfer'
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))


def transfer_config(node):
    path = Path(node['transfer_config'])
    config = json.loads(path.read_text(encoding='utf-8-sig'))
    if (config['instance'] != node['transfer_instance'] or config['cloud_scratch'] != node['outbox']
            or ('transfer_state' in node and config['cloud_state'] != node['transfer_state'])):
        raise StateError('ResearchTransfer instance, outbox or queue differs from the node binding')
    return config, path.parent / 'runtime' / 'queue.sqlite3'


def package_facts(package, node):
    archive_key = (package.get('drive_relative', package['relative']) + '/' + package['name']).casefold()
    key = json.dumps([node['transfer_instance'], archive_key, package['size'], package['sha256']],
                     separators=(',', ':'))
    return {**package, 'instance': node['transfer_instance'], 'id': hashlib.sha256(key.encode()).hexdigest()}


def submit(node, facts):
    config, _ = transfer_config(node)
    transfer_modules()
    from worker import run_cloud

    request = dict(source=facts['source'], relative=facts.get('drive_relative', facts['relative']), disposable=True)
    if 'drive_relative' in facts:
        request['mode'] = 'drive'
    result = run_cloud(config, 'submit', '--stdin', records=[request])
    if result != [facts['id']]:
        raise StateError('Cloud queue registered different package content')
    return facts['id']


def inspect(node, facts):
    config, path = transfer_config(node)
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=15)) as db:
        db.row_factory = sqlite3.Row
        row = db.execute('SELECT * FROM jobs WHERE id=?', (facts['id'],)).fetchone()
        if not row:
            return {'stage': 'awaiting_worker'}
        job = json.loads(row['job'])
        relative = facts.get('drive_relative', facts['relative'])
        if job['relative'] != relative or any(job[key] != facts[key] for key in ('id', 'instance', 'name', 'size', 'sha256')):
            raise StateError('Worker job differs from the sealed package')
        progress = {key: row[key] for key in ('stage', 'bytes', 'rate', 'error', 'detail')}
        if row['stage'] != 'done':
            return progress
        values = {}
        for prefix in ('drive_folder:', 'verified:', 'timing:'):
            value = db.execute('SELECT value FROM state WHERE key=?', (prefix + facts['id'],)).fetchone()
            values[prefix] = json.loads(value[0]) if value else None
    if 'drive_relative' in facts:
        receipt = {key: facts[key] for key in ('id', 'instance', 'relative', 'name', 'size', 'sha256', 'drive_relative')}
        if (job.get('mode') != 'drive' or not values['drive_folder:'] or
                values['verified:'] != {key: facts[key] for key in ('size', 'sha256')}):
            raise StateError('Netdisk verification does not match the sealed package')
        return {**progress, 'receipt': {**receipt, 'stage': 'done', 'drive_folder': values['drive_folder:'],
                                      'timing': values['timing:']}}

    transfer_modules()
    from windows import receipt_identity
    from transfer_core import hash_file

    file, identity = receipt_identity(config, job)
    if not values['drive_folder:']:
        raise StateError('Worker has no verified Quark folder identity')
    if list(identity) != values['verified:'] and hash_file(file)[0] != facts['sha256']:
        raise StateError('Local archive changed after the worker acknowledgement')
    receipt = {key: facts[key] for key in ('id', 'instance', 'relative', 'size', 'sha256')}
    return {**progress, 'receipt': {**receipt, 'stage': 'done', 'local_file': str(file),
                                   'drive_folder': values['drive_folder:'], 'timing': values['timing:']}}


def panel_request(node, batch, action, timeout=0, retry=False):
    config, path = transfer_config(node)
    if config.get('archive_mode') != 'drive':
        raise StateError('Configure this worker with archive_mode=drive')
    transfer_modules()
    from transfer_core import Queue
    queue = Queue(path)
    identifier = f'{batch}:{action}'
    with queue_change(path.parent) as change:
        previous = queue.state('panel_request')
        if previous and previous['id'] != identifier:
            result = queue.state('panel_result')
            if not result or result['id'] != previous['id']:
                raise StateError('Another AutoPanel operation is in progress')
        if retry:
            result = queue.state('panel_result')
            if result and result['id'] == identifier and result.get('error'):
                queue.take_state('panel_result')
        queue.put_state('panel_request', {'id': identifier, 'action': action, 'batch': batch})
        (path.parent / 'worker.wake').touch()
        deadline = time.monotonic() + timeout
        while True:
            result = queue.state('panel_result')
            if result and result['id'] == identifier:
                if result.get('error'):
                    raise StateError(f'{node["id"]}: {result["error"]}: {result["detail"]}')
                return result
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not change(remaining):
                return None


@contextmanager
def queue_change(directory):
    if os.name != 'nt':
        raise StateError('Archive subscriptions run on the Windows coordinator')
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.FindFirstChangeNotificationW.argtypes = (wintypes.LPCWSTR, wintypes.BOOL, wintypes.DWORD)
    kernel.FindFirstChangeNotificationW.restype = wintypes.HANDLE
    kernel.FindNextChangeNotification.argtypes = (wintypes.HANDLE,)
    kernel.FindNextChangeNotification.restype = wintypes.BOOL
    kernel.FindCloseChangeNotification.argtypes = (wintypes.HANDLE,)
    kernel.FindCloseChangeNotification.restype = wintypes.BOOL
    kernel.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    handle = kernel.FindFirstChangeNotificationW(str(directory), False, 0x19)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())

    def changed(seconds):
        status = kernel.WaitForSingleObject(handle, max(0, int(seconds * 1000)))
        if status == 0:
            if not kernel.FindNextChangeNotification(handle):
                raise ctypes.WinError(ctypes.get_last_error())
            return True
        if status == 258:
            return False
        raise ctypes.WinError(ctypes.get_last_error())

    try:
        yield changed
    finally:
        kernel.FindCloseChangeNotification(handle)


def wait(batch, lease, seconds, after=None):
    _, node = batch.run_request(lease)
    facts = next((facts for key, facts, _ in batch.transfers() if key == lease), None)
    if facts is None:
        raise StateError('Register the archive before subscribing')
    _, path = transfer_config(node)
    with queue_change(path.parent) as change:
        deadline = time.monotonic() + min(45, max(0, seconds))
        while True:
            result = inspect(node, facts)
            if 'receipt' in result:
                batch.archive(lease, facts, result['receipt'])
                return result
            if result.get('error') or result != after or not change(deadline - time.monotonic()):
                return result
