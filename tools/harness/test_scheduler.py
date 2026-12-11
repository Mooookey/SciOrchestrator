"""Regression coverage for the project-independent control plane."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import hashlib
import json
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import orchestrator
from scheduler import Scheduler, ScheduleError
from snapshot import export, restore


class Scheduling(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.schedule = Scheduler(self.base / 'active')
        self.schedule.init()
        self.config = {'runtime': '/tmp/work', 'python': '/usr/bin/python3', 'runner': '/tmp/job_runner.py',
                       'outbox': '/tmp/outbox', 'transfer_state': '/tmp/transfer',
                       'transfer_config': 'transfer.json', 'transfer_instance': 'instance'}
        self.job = {'steps': [{'name': 'work', 'argv': ['true']}]}
        self.schedule.queue('create', 'shared', mode='shared')
        self.schedule.queue('create', 'timed', mode='exclusive')
        self.schedule.open('alpha', 'shared')
        self.schedule.open('beta', 'shared')
        self.schedule.node('register', 'large', {**self.config, 'max_runs': 3, 'vram_mib': 60000})
        self.schedule.node('register', 'small', {**self.config, 'max_runs': 1, 'vram_mib': 15000})

    def facts(self, name, mib=None, **extra):
        row = self.schedule.nodes()[name]
        total = mib or row['config'].get('vram_mib', 15000)
        return {'node': name, 'revision': row['revision'], 'gpu_uuid': 'GPU-' + name,
                'free_mib': total, 'total_mib': total, 'compute_pids': [],
                'free_bytes': 1024**4, **extra}

    def ready(self, batch, comparison, queue=None, job=None):
        self.schedule.prepare(batch, comparison, job or self.job)
        if queue:
            self.schedule.queue('move', queue, comparisons=[{'batch': batch, 'comparison': comparison}])
        return self.schedule.assign(batch, 'execute', batch + '-' + comparison, comparison=comparison)['session']

    def lease(self, batch, comparison, peak=16000, observations=None, queue=None, job=None):
        session = self.ready(batch, comparison, queue=queue, job=job)
        return self.schedule.claim(batch, comparison, session, 1, peak,
                                   observations or [self.facts('large')])

    def finish(self, batch, lease):
        return self.schedule.observe(batch, lease, {'status': 'finished', 'events': [
            {'lease': lease, 'kind': 'finished', 'seq': 1}]})

    def test_heterogeneous_fit_concurrency_and_single_comparison(self):
        session = self.ready('alpha', 'ref')
        small, large = self.facts('small'), self.facts('large')
        observed = [small, large]
        ref = self.schedule.claim('alpha', 'ref', session, 1, 16000, observed)
        self.assertEqual(ref['node'], 'large')
        with self.assertRaisesRegex(ScheduleError, 'active lease'):
            self.schedule.claim('alpha', 'ref', session, 1, 16000, observed)
        sessions = [self.ready(batch, 'variant') for batch in ('alpha', 'beta')]

        def contend(batch, session):
            try:
                return self.schedule.claim(batch, 'variant', session, 1, 30000, observed)
            except ScheduleError as error:
                return str(error)

        with ThreadPoolExecutor(2) as threads:
            results = list(threads.map(contend, ('alpha', 'beta'), sessions))
        self.assertEqual(sum(isinstance(r, dict) for r in results), 1)
        self.assertIn('Insufficient VRAM', next(r for r in results if isinstance(r, str)))
        self.assertEqual(len(self.schedule.status()['leases']), 2)
        unknown = self.schedule.observe('alpha', ref['lease'], {'status': 'unknown'})
        self.assertEqual(unknown['phase'], 'unknown')
        self.finish('alpha', ref['lease'])
        self.assertEqual(len(self.schedule.status()['leases']), 1)

    def test_reservation_split_merge_and_live_configuration(self):
        running = self.lease('alpha', 'ongoing')
        timer = self.ready('alpha', 'measure', queue='timed')
        self.schedule.reserve('alpha', 'large', 'measure')
        self.assertEqual(len(self.schedule.status()['reservations']), 1)
        with self.assertRaisesRegex(ScheduleError, 'reserved'):
            self.lease('beta', 'blocked')
        small = self.lease('beta', 'other-node', 10000, [self.facts('small')])
        self.assertEqual(small['node'], 'small')
        with self.assertRaisesRegex(ScheduleError, 'drained'):
            self.schedule.claim('alpha', 'measure', timer, 1, 10000, [self.facts('large')])
        self.finish('alpha', running['lease'])
        measure = self.schedule.claim('alpha', 'measure', timer, 1, 10000, [self.facts('large')])
        self.assertEqual(measure['mode'], 'exclusive')
        self.assertEqual(self.schedule.status()['reservations'], [])
        before = self.facts('large')
        self.schedule.node('update', 'large', {'max_runs': 1})
        with self.assertRaisesRegex(ScheduleError, 'configuration changed'):
            self.lease('beta', 'stale', 1000, [before])
        self.schedule.queue('split', 'split', mode='shared', batches=['beta'])
        self.schedule.queue('merge', 'shared', sources=['split'])
        self.assertIn('beta', self.schedule.queue('get', 'shared')['batches'])
        self.assertEqual(self.schedule.attempt('alpha', measure['lease'])['queue'], 'timed')
        self.schedule.reserve('alpha', 'large', 'measure')
        self.assertTrue(self.schedule.reserve('alpha', 'large', 'measure', cancel=True)['cancelled'])

    def test_independent_analysis_handover_and_archive_reference(self):
        source = self.lease('alpha', 'source', job={
            **self.job, 'artifacts': ['checkpoint'], 'package_bytes': 50})
        lease = source['lease']
        self.finish('alpha', lease)
        with self.assertRaisesRegex(ScheduleError, 'independent'):
            self.schedule.assign('alpha', 'analysis', 'alpha-source', lease=lease)
        analyst = self.schedule.assign('alpha', 'analysis', 'independent', lease=lease)
        self.assertEqual(self.schedule.context(None, 'independent')['attempt']['lease'], lease)
        self.schedule.settle('alpha', lease, 'independent', analyst['version'], 'valid', 'report.md')
        self.schedule.archive_state('alpha', lease, package={'size': 10})
        self.schedule.archive_state('alpha', lease, receipt={'verified': True})
        self.ready('beta', 'reuse', job={**self.job, 'inputs': [
            {'path': '/tmp/checkpoint', 'sha256': 'a' * 64, 'lease': lease}]})
        with self.assertRaisesRegex(ScheduleError, 'references'):
            self.schedule.archive_state('alpha', lease, reclaim=True)
        self.schedule.close('beta')
        self.schedule.archive_state('alpha', lease, reclaim=True)
        self.schedule.archive_state('alpha', lease, released=True)
        self.schedule.close('alpha')

    def test_power_resumes_after_panel_disconnect(self):
        self.schedule.node('update', 'large', {'console_instance': 'instance', 'transfer_config': 'local.json'})
        self.lease('alpha', 'compute')
        with patch.object(orchestrator, 'rpc') as rpc, patch.object(orchestrator.archive, 'panel_request') as panel:
            phase = orchestrator.power(self.schedule, 'large', 'cpu', folder='folder')
            self.assertEqual(phase['stage'], 'draining')
            rpc.assert_not_called()
            lease = self.schedule.status()['leases'][0]['lease']
            self.finish('alpha', lease)
            rpc.return_value = {'gpu_count': 1, 'compute_pids': []}
            panel.side_effect = RuntimeError('disconnect')
            with self.assertRaisesRegex(RuntimeError, 'disconnect'):
                orchestrator.power(self.schedule, 'large', 'cpu')
            rpc.return_value = {'gpu_count': 0}
            panel.side_effect = None
            panel.return_value = True
            result = orchestrator.power(self.schedule, 'large', 'cpu')
            self.assertEqual(result['stage'], 'complete')
            self.assertEqual(rpc.call_count, 2)

    def test_native_snapshot_is_repeatable(self):
        lease = self.lease('alpha', 'run')['lease']
        self.finish('alpha', lease)
        path = self.base / 'export.zip'
        export(self.schedule, path)
        new = Scheduler(self.base / 'restored')
        self.assertTrue(restore(new, path, dry_run=True)['dry_run'])
        self.assertFalse(new.root.exists())
        restore(new, path)
        self.assertEqual(new.status('alpha'), self.schedule.status('alpha'))
        self.assertTrue(restore(new, path)['already_imported'])

    def test_hook_recovers_the_exact_new_session(self):
        from harness import hook

        lease = self.lease('alpha', 'run')['lease']
        event = {'hook_event_name': 'SessionStart', 'source': 'compact', 'session_id': 'alpha-run'}
        with patch.dict('os.environ', {'SCIORCHESTRATOR_WORKSPACE': str(self.schedule.root)}):
            output = hook(event)
            self.assertEqual(json.loads(output['hookSpecificOutput']['additionalContext'])['attempt']['lease'],
                             lease)

    def test_legacy_snapshot_retains_ledger_and_artifact(self):
        source = self.base / 'legacy'
        batch = source / '20261209-111111'
        batch.mkdir(parents=True)
        (batch / 'report.md').write_bytes(b'evidence')
        with closing(sqlite3.connect(batch / 'state.sqlite3')) as db, db:
            db.executescript('CREATE TABLE meta(key,value); CREATE TABLE attempt(phase,verdict);')
            db.executemany('INSERT INTO meta VALUES (?,?)',
                           [('binding', json.dumps({'nodes': []})), ('closed', 'false')])
            db.execute("INSERT INTO attempt VALUES ('finished',NULL)")
        path = self.base / 'old.zip'
        export(self.schedule, path, legacy_root=source)
        new = Scheduler(self.base / 'restored')
        restore(new, path)
        imported = new.root / 'legacy' / 'experiments' / batch.name
        self.assertEqual(hashlib.sha256((imported / 'report.md').read_bytes()).digest(),
                         hashlib.sha256((batch / 'report.md').read_bytes()).digest())
        with closing(sqlite3.connect(imported / 'state.sqlite3')) as db:
            self.assertEqual(db.execute('SELECT * FROM attempt').fetchall(), [('finished', None)])


if __name__ == '__main__':
    unittest.main()
