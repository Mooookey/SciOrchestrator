"""Exercise new batch input, review, handoff and lifecycle contracts without a GPU."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import archive
from batch_inputs import plan_digest
from harness import batch_power, context, hook
from state import Batch, StateError


class BatchV2(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.config = {'seed': 17, 'data': {'root': '/data/synthetic'}, 'eval': {}}
        self.baseline = '1' * 40
        self.commit = '2' * 40
        self.batch, self.binding = self.make_batch('20261205-180000', 'READOUT', self.baseline)

    def make_batch(self, batch_id, exp, baseline):
        batch = Batch(self.root / batch_id)
        plan = batch.directory / 'plan' / 'README.md'
        plan.parent.mkdir(parents=True)
        plan.write_text('# Science\n\n## Derived\n', encoding='utf-8')
        (batch.directory / 'config.json').write_text(json.dumps(self.config), encoding='utf-8')
        (batch.directory / 'matrix.json').write_text(json.dumps({'families': [
            {'id': exp, 'folder': exp, 'plan': 'README.md#derived', 'items': ['fast'], 'allowance': 1},
        ]}), encoding='utf-8')
        nodes = [
            {'id': host, 'route': host, 'console_instance': host, 'transfer_instance': host,
             'root': '/runs/' + host, 'repository': '/code', 'runner': '/runner.py', 'python': '/python',
             'outbox': '/outbox', 'transfer_state': '/queue', 'enabled': True, 'expected_bytes': 10,
             'package_bytes': 20, 'reserve_bytes': 50, 'runner_sha256': 'f' * 64}
            for host in ('host-a', 'host-b')
        ]
        return batch, {'batch': batch_id, 'baseline': baseline, 'source_remote': 'git',
                       'nodes': nodes, 'scene': 'synthetic', 'scene_root': '/data/synthetic',
                       'seed': 17, 'evaluation': {}, 'input': {'poses_sha256': 'a' * 64,
                                                            'point_cloud_sha256': 'b' * 64},
                       'plan_ref': 'plan/README.md', 'plan_sha256': plan_digest(plan),
                       'config': 'config.json', 'matrix': 'matrix.json', 'quark_root': 'HER-GF'}

    def handoff(self, path):
        path = 'handoffs/READOUT/' + path
        file = self.batch.directory / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text('actual evidence', encoding='utf-8')
        return path

    def prepare(self, identifier, commit, **extra):
        return self.batch.prepare(identifier=identifier, exp='READOUT', variant=identifier,
                                  commit=commit, config=self.config, node='host-a',
                                  item=None, reference=None, **extra)

    def run_and_settle(self, identifier, version):
        node = 'host-a'
        assigned = self.batch.assign('READOUT', 'execute', 'exec', version)
        run = self.batch.claim(identifier, node, 'exec', assigned['version'],
                               {'gpu_idle': True, 'free_bytes': 1000}, self.batch.capacity_snapshot(node))
        lease = run['lease']
        self.assertNotIn('gpu', run)
        self.batch.observe(lease, [{'lease': lease, 'seq': 1, 'kind': 'started'}])
        subject = Path(run['relative']).name
        start = self.handoff(f'execution/{subject}/start.md')
        self.batch.handoff('READOUT', 'exec', assigned['version'], start, lease=lease, stage='start')
        resume = hook({'hook_event_name': 'SessionStart', 'session_id': 'exec', 'source': 'compact'}, self.root)
        self.assertIn(str(self.batch.directory / start), resume['hookSpecificOutput']['additionalContext'])
        self.batch.observe(lease, [{'lease': lease, 'seq': 2, 'kind': 'finished'}])
        finished = self.handoff(f'execution/{subject}/finished.md')
        returned = self.batch.handoff('READOUT', 'exec', assigned['version'], finished, lease=lease, stage='finished')
        analysis = self.batch.assign('READOUT', 'analysis', 'analysis', returned['version'])
        evidence = self.handoff(f'analysis/{subject}.md')
        for _ in range(2):
            self.batch.settle(lease, 'analysis', analysis['version'], 'valid', evidence)
        returned = self.batch.handoff('READOUT', 'analysis', analysis['version'], evidence, lease=lease)
        return run, returned['version']

    def test_batch_switch_and_review(self):
        self.batch.initialize(self.binding, None)
        second, binding = self.make_batch('20261205-180001', 'OTHER', '3' * 40)
        second.initialize(binding, None)
        self.assertEqual(second.status()['families'][0]['exp'], 'OTHER')
        self.assertIn('预期信号', context(self.batch, exp='READOUT', role='execute'))
        with self.assertRaisesRegex(StateError, 'review'):
            self.prepare('new', self.commit)
        self.batch.assign('READOUT', 'code', 'code', 0)
        path = self.handoff(f'implementation/{self.commit}.md')
        self.batch.handoff('READOUT', 'code', 1, path, commit=self.commit)
        self.batch.assign('READOUT', 'review', 'review', 2)
        path = self.handoff(f'review/{self.commit}.md')
        self.batch.handoff('READOUT', 'review', 3, path, commit=self.commit, approved=True)
        self.prepare('baseline', self.baseline)
        self.batch.prepare(identifier='fast', exp='READOUT', variant='fast', commit=self.commit,
                           config=self.config, node='host-a', item='fast', reference='baseline')
        with self.assertRaisesRegex(StateError, 'finish'):
            self.batch.begin_power('cpu')
        first, version = self.run_and_settle('baseline', 4)
        second, _ = self.run_and_settle('fast', version)

        def panel(node, batch, action, **kwargs):
            return None if action == 'drain-off' and node['id'] == 'host-b' else {'power': 'off'}

        probes = [{'ok': True, 'node': host, 'gpu_count': 1, 'gpu_idle': True} for host in ('host-a', 'host-b')]
        with patch('harness.archive.panel_request', side_effect=panel) as provider, patch(
                'harness.probe_nodes', return_value=probes):
            result = batch_power(self.batch, 'cpu')
        self.assertEqual(result['nodes'], {'host-a': 'stopped'})
        self.assertCountEqual([call.args[2] for call in provider.call_args_list], ['drain-off', 'drain-off'])
        self.batch.record_power('host-b', 'cpu', 'stopped')
        self.batch.record_power('host-a', 'cpu', 'cpu')
        self.batch.record_power('host-b', 'cpu', 'cpu')
        with self.assertRaisesRegex(StateError, 'archives=2'):
            self.batch.begin_power('off')

        for run in (first, second):
            facts = archive.package_facts({'name': run['comparison'] + '.tar', 'size': 25,
                                           'sha256': 'b' * 64, 'relative': run['relative'],
                                           'source': '/outbox/package.tar',
                                           'drive_relative': self.binding['batch']}, self.binding['nodes'][0])
            self.batch.archive(run['lease'], facts)
            with self.assertRaisesRegex(StateError, 'receipt'):
                self.batch.reclaim(run['lease'])
            receipt = {**facts, 'drive_folder': 'batch-folder', 'stage': 'done'}
            self.batch.archive(run['lease'], facts, receipt)
            self.batch.reclaim(run['lease'])
            self.batch.reclaim(run['lease'], finish=True)

        with self.assertRaisesRegex(StateError, 'shut down'):
            self.batch.close()
        with patch('harness.archive.panel_request', return_value={'power': 'off'}):
            self.assertTrue(batch_power(self.batch, 'off')['complete'])
        self.batch.close()

    def test_rejects_changed_plan_and_missing_alias(self):
        binding = {**self.binding, 'plan_sha256': 'f' * 64}
        with self.assertRaisesRegex(ValueError, 'plan_sha256'):
            self.batch.initialize(binding, None)
        self.binding['nodes'][1]['id'] = self.binding['nodes'][0]['id']
        with self.assertRaisesRegex(ValueError, 'distinct id'):
            self.batch.initialize(self.binding, None)
