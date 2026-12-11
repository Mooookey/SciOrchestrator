"""Linux subprocess, event cursor and source-side archive integration."""

import json
import os
from pathlib import Path
import sqlite3
import sys
from contextlib import closing
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

if os.name != 'nt':
    from job_runner import Runner


@unittest.skipIf(os.name == 'nt', 'Linux runner uses flock and inotify')
class JobRunnerTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name)
        binary = self.base / 'nvidia-smi'
        binary.write_text("""#!/bin/sh
case "$1" in
--query-gpu=*) echo 'GPU-fixture, fixture, 1000, 900' ;;
--query-compute-apps=*) : ;;
esac
""", encoding='utf-8')
        binary.chmod(0o755)
        self.addCleanup(patch.stopall)
        patch.dict(os.environ, {'PATH': str(self.base) + os.pathsep + os.environ.get('PATH', '')}).start()
        self.runner = Runner(self.base / 'runtime')

    def spec(self, key, steps, **job):
        return {'lease': key * 32, 'batch': 'fixture', 'comparison': 'test-' + key, 'node': 'test',
                'gpu_uuid': 'GPU-fixture', 'peak_mib': 10, 'mode': 'shared',
                'job': {'steps': steps, **job}}

    def terminal(self, lease):
        after = 0
        for _ in range(12):
            result = self.runner.wait({'lease': lease, 'after': after, 'seconds': 4})
            if result['events']:
                after = result['events'][-1]['seq']
            if result['status'] not in ('running', 'unknown'):
                return result
        self.fail('no terminal event observed')

    def source_receipt(self, spec, package):
        queue = self.base / 'queue.sqlite3'
        payload = {**package, 'relative': package['drive_relative'], 'instance': 'source', 'mode': 'drive'}
        with closing(sqlite3.connect(queue)) as db, db:
            db.executescript('CREATE TABLE jobs(id,stage,job); CREATE TABLE state(key,value);')
            db.execute('INSERT INTO jobs VALUES (?,?,?)', ('package-id', 'received', json.dumps(payload)))
            db.execute('INSERT INTO state VALUES (?,?)', ('readback:package-id', json.dumps(
                {key: package[key] for key in ('size', 'sha256')})))
        return {'lease': spec['lease'], 'transfer_state': str(self.base), 'receipt': {
            **package, 'id': 'package-id', 'instance': 'source', 'stage': 'done', 'drive_folder': 'folder'}}

    def test_same_gpu_two_processes_archive_and_reclaim(self):
        requests = []
        for key in ('a', 'b'):
            gate = self.base / key
            os.mkfifo(gate)
            argv = [sys.executable, '-c', 'import pathlib,sys; open(sys.argv[1]).read(); '
                    'pathlib.Path(sys.argv[2]).write_text("artifact")', str(gate), '{output}/item']
            requests.append(self.spec(key, [{'name': 'work', 'argv': argv, 'outputs': ['item']}],
                                      artifacts=['item']))
        first, second = requests
        self.assertEqual(self.runner.start(first)['status'], 'running')
        self.assertEqual(self.runner.start(first)['status'], 'running')
        self.assertEqual(self.runner.start(second)['status'], 'running')
        for request, gate in zip(requests, ('a', 'b')):
            (self.base / gate).write_text('go', encoding='utf-8')
            self.assertEqual(self.terminal(request['lease'])['status'], 'finished')
        outbox = self.base / 'outbox'
        outbox.mkdir()
        package = self.runner.seal({'lease': first['lease'], 'outbox': str(outbox)})
        receipt = self.source_receipt(first, package)
        changed = {**receipt, 'receipt': {**receipt['receipt'], 'sha256': 'bad'}}
        with self.assertRaisesRegex(ValueError, 'differs'):
            self.runner.release(changed)
        self.assertTrue(Path(package['source']).is_file())
        released = self.runner.release(receipt)
        self.assertEqual(self.runner.release(receipt), released)
        self.assertFalse(Path(package['source']).exists())
        self.assertTrue((self.runner.task(second['lease']) / 'output/item').is_file())

    def test_failed_step_can_retry_and_never_started_can_cancel(self):
        argv = [sys.executable, '-c', 'import pathlib,sys; p=pathlib.Path(sys.argv[1]); '
                'ok=p.exists(); p.touch(); sys.exit(not ok)', '{output}/initial']
        spec = self.spec('c', [{'name': 'work', 'argv': argv}])
        self.runner.start(spec)
        self.assertEqual(self.terminal(spec['lease'])['status'], 'failed')
        previous = self.runner.events(self.runner.task(spec['lease']))[-1]
        self.runner.start({**spec, 'retry_seq': previous['seq']})
        self.assertEqual(self.terminal(spec['lease'])['status'], 'finished')
        unused = self.spec('d', [{'name': 'work', 'argv': argv}])
        self.assertEqual(self.runner.cancel(unused)['status'], 'cancelled')
        self.assertEqual(self.runner.start(unused)['status'], 'cancelled')


if __name__ == '__main__':
    unittest.main()
