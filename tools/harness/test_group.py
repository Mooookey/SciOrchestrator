"""Shared scheduling behavior with local batch state and no cloud side effects."""

from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from concurrent.futures import ThreadPoolExecutor
import json
import unittest

from group import Group
from harness import dispatch, group_power, hook
from state import StateError
import test_batch_v2


class SharedBatches(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.config = {'seed': 17, 'data': {'root': '/data/synthetic'}, 'eval': {}}
        self.baseline = '1' * 40
        self.ids = ['20261209-100000', '20261209-100001', '20261209-100002']
        self.batches = []
        for name in self.ids:
            batch, binding = test_batch_v2.BatchV2.make_batch(self, name, 'READOUT', self.baseline)
            binding['group'] = {'batches': self.ids, 'reference': 'B0',
                                'reference_family': 'READOUT', 'reference_node': 'host-a',
                                'frozen_manifests': ['candidate-pool'], 'same_node_artifacts': ['time']}
            for node in binding['nodes']:
                node['root'] = '/runs/' + name
                node['shared_gpu_lock'] = True
            batch.initialize(binding, batch.directory)
            Group(batch).initialize()
            self.batches.append(batch)
        self.primary = self.batches[0]
        self.group = Group(self.primary)
        self.prepare(self.primary, 'B0', save_steps=[3500, 20000], runtime_benchmark=True)

    def prepare(self, batch, name, **kwargs):
        batch.prepare(identifier=name, exp='READOUT', variant=name, node='host-a',
                      item=None, reference=None, commit=self.baseline, config=self.config, **kwargs)
        return batch.assign('READOUT', 'execute', 'exec-' + name, 0)['version']

    def claim(self, batch, identifier):
        group = Group(batch)
        with group.locked() as db:
            group.check_comparison(db, identifier, 'host-a')
            inventory = group.capacity('host-a', {'gpu_idle': True, 'free_bytes': 1000})
            return batch.claim(identifier, 'host-a', 'exec-' + identifier, 1,
                               inventory, batch.capacity_snapshot('host-a'))

    def test_reference_only_and_group_recovery_context(self):
        for batch in self.batches:
            batch.bind_root('root-chat')
        resumed = hook({'hook_event_name': 'SessionStart', 'source': 'resume', 'session_id': 'root-chat'}, self.root)
        for name in self.ids:
            self.assertIn(name, resumed['hookSpecificOutput']['additionalContext'])
        self.prepare(self.batches[1], 'other')
        with self.assertRaisesRegex(StateError, 'Only the shared B0'):
            self.claim(self.batches[1], 'other')
        with self.assertRaisesRegex(StateError, 'final shutdown'):
            group_power(self.group, 'cpu')

    def test_cross_batch_claim_and_disconnect(self):
        with self.group.locked() as db:
            db.execute("UPDATE control SET mode='running'")
        self.prepare(self.batches[1], 'other')
        barrier = Barrier(2)

        def contend(batch, name):
            barrier.wait()
            try:
                return self.claim(batch, name)
            except StateError as error:
                return str(error)

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = [job.result() for job in (executor.submit(contend, self.primary, 'B0'),
                                               executor.submit(contend, self.batches[1], 'other'))]
        run = next(result for result in results if isinstance(result, dict))
        self.assertTrue(any('occupied' in result for result in results if isinstance(result, str)))
        source = self.batches[self.ids.index(run['batch'])]
        source.observe(run['lease'], [], reachable=False)
        with self.assertRaisesRegex(StateError, 'occupied or needs reconciliation'):
            Group(self.batches[1] if source == self.primary else self.primary).capacity(
                'host-a', {'gpu_idle': True, 'free_bytes': 1000})

    def test_verified_b0_pauses_group_and_preserves_source(self):
        request = self.claim(self.primary, 'B0')
        lease = request['lease']
        self.primary.observe(lease, [{'lease': lease, 'seq': 1, 'kind': 'finished'}])
        finished = self.primary.handoff('READOUT', 'exec-B0', 1,
                                        self.handoff('execution/B0-a01/finished.md'), stage='finished', lease=lease)
        version = self.primary.assign('READOUT', 'analysis', 'independent', finished['version'])['version']
        self.primary.settle(lease, 'independent', version, 'valid', self.handoff('analysis/B0-a01.md'))
        assets = {name: {'path': '/runs/' + self.ids[0] + '/runs/' + request['relative'] + '/' + name,
                         'size': 100, 'sha256': 'a' * 64}
                  for name in ('b0-resume-3500', 'b0-resume-20000', 'b0-selected-resume', 'b0-model', 'b0-summary',
                               'b0-control-counts', 'b0-evaluation', 'b0-benchmark')}
        with self.assertRaisesRegex(StateError, 'verified archive receipt'):
            with self.group.locked() as db:
                self.group.publish(db, lease, assets, reference=True)
        facts = {'id': 'b' * 64, 'instance': 'host-a', 'name': 'B0.tar', 'relative': request['relative'],
                 'size': 100, 'sha256': 'c' * 64, 'drive_relative': self.ids[0]}
        receipt = {**facts, 'drive_folder': 'verified', 'stage': 'done'}
        self.primary.archive(lease, facts, receipt)
        with self.group.locked() as db:
            self.group.publish(db, lease, assets, reference=True)
            self.assertEqual(self.group.mode(db), 'paused')
            with self.assertRaisesRegex(StateError, 'retained'):
                self.group.guard_reclaim(db, lease)
        with self.assertRaisesRegex(StateError, 'paused'):
            self.claim(self.primary, 'B0')
        self.assertEqual(dispatch(self.primary, 'resume-group', {})['mode'], 'running')
        self.assertEqual(self.primary.status()['attempts'][0]['reclaim_state'], 'retained')

    def test_candidate_pool_remains_frozen_and_times_are_node_local(self):
        path = self.batches[2].directory / 'candidate-pool.md'
        path.write_text('Frozen cost matching inputs', encoding='utf-8')
        dispatch(self.batches[2], 'freeze-manifest', {'name': 'candidate-pool', 'path': path.name})
        with self.group.locked() as db:
            self.group.available(db, ['candidate-pool'], 'host-a')
            db.execute('INSERT INTO artifact VALUES (?,?,?,?,?)', ('time', 'host-a', self.ids[0], 'lease', '{}'))
            self.group.available(db, ['time'], 'host-a')
            with self.assertRaisesRegex(StateError, 'Waiting for verified input: time'):
                self.group.available(db, ['time'], 'host-b')
            path.write_text('Changed candidate pool', encoding='utf-8')
            with self.assertRaisesRegex(StateError, 'manifest changed'):
                self.group.available(db, ['candidate-pool'], 'host-a')

    def test_pause_stops_cross_batch_claims_and_preserves_received_events(self):
        with self.assertRaisesRegex(StateError, 'Complete B0'):
            dispatch(self.primary, 'pause-group', {})
        with self.group.locked() as db:
            db.execute("UPDATE control SET mode='running'")
        self.prepare(self.batches[1], 'other')
        run = self.claim(self.primary, 'B0')
        lease = run['lease']
        self.primary.observe(lease, [{'lease': lease, 'seq': 1, 'kind': 'started'}])
        self.assertEqual(dispatch(self.batches[1], 'pause-group', {})['mode'], 'paused')
        with self.assertRaisesRegex(StateError, 'paused'):
            self.claim(self.batches[1], 'other')
        self.assertEqual(self.primary.status()['attempts'][0]['phase'], 'running')
        self.primary.observe(lease, [{'lease': lease, 'seq': 2, 'kind': 'finished'}])
        self.assertEqual(self.primary.status()['attempts'][0]['phase'], 'finished')
        self.assertEqual(dispatch(self.primary, 'resume-group', {})['mode'], 'running')
        self.assertEqual(self.claim(self.batches[1], 'other')['comparison'], 'other')

    def test_conditional_batch_requires_coverage_and_shares_admission(self):
        with self.primary.write() as db:
            db.execute("INSERT INTO family(exp,folder,card,allowance) VALUES ('E21','E21','card',0)")
            for n in range(1, 20):
                exp = f'E{n:02d}'
                db.execute('INSERT INTO family(exp,folder,card,allowance) VALUES (?,?,?,1)', (exp, exp, 'card'))
                db.execute('INSERT INTO item(exp,id,outcome) VALUES (?,?,?)',
                           (exp, 'initial', 'measured' if n != 1 else None))
        with self.group.locked() as db:
            db.execute("UPDATE control SET mode='running'")
        child, binding = test_batch_v2.BatchV2.make_batch(self, '20261209-100004', 'E21', self.baseline)
        primary = self.primary.binding()
        binding.update(group=primary['group'], conditional_family='E21',
                       nodes=[{**node, 'root': '/runs/' + child.directory.name} for node in primary['nodes']])
        matrix_path = child.directory / 'matrix.json'
        matrix = json.loads(matrix_path.read_text())
        item = 'E21-V02-01'
        matrix['families'][0].update(items=[item], allowance=2)
        matrix_path.write_text(json.dumps(matrix))
        child.initialize(binding, child.directory)
        Group(child).initialize()
        path = child.directory / 'nominations.md'
        path.write_text('Documented candidate and upstream evidence', encoding='utf-8')
        with self.assertRaisesRegex(StateError, 'not been attached'):
            dispatch(child, 'group-status', {})
        with self.assertRaisesRegex(StateError, 'coverage of E01'):
            dispatch(child, 'attach-batch', {'path': path.name})
        with self.assertRaisesRegex(StateError, 'still need disposition'):
            group_power(self.group, 'cpu')
        with self.primary.write() as db:
            db.execute("UPDATE item SET outcome='measured' WHERE exp='E01'")
        dispatch(child, 'attach-batch', {'path': path.name})
        self.assertEqual(dispatch(self.primary, 'group-status', {})['conditional_batches'][0]['batch'],
                         child.directory.name)
        for batch in [*self.batches, child]:
            batch.bind_root('root-chat')
        resumed = hook({'hook_event_name': 'SessionStart', 'source': 'resume', 'session_id': 'root-chat'}, self.root)
        self.assertIn(child.directory.name, resumed['hookSpecificOutput']['additionalContext'])
        original = self.claim(self.primary, 'B0')
        with Group(child).locked() as db:
            with self.assertRaisesRegex(StateError, 'occupied'):
                Group(child).capacity('host-a', {'gpu_idle': True, 'free_bytes': 1000}, shared=db)
            with self.assertRaisesRegex(StateError, 'unsettled work'):
                self.group.resolve(db, 'E21', self.handoff('analysis/integration.md'))
        self.primary.observe(original['lease'], [], reachable=False)
        with Group(child).locked() as db:
            with self.assertRaisesRegex(StateError, 'reconciliation'):
                Group(child).capacity('host-a', {'gpu_idle': True, 'free_bytes': 1000}, shared=db)
        path.write_text('Different candidate', encoding='utf-8')
        with Group(child).locked() as db:
            with self.assertRaisesRegex(StateError, 'evidence changed'):
                Group(child).check_admission(db, item, 'host-b')
        with child.write() as db:
            db.execute("UPDATE item SET outcome='measured' WHERE id=?", (item,))
        dispatch(self.primary, 'resolve-condition', {'family': 'E21', 'path': self.handoff('analysis/integration.md')})
        with Group(child).locked() as db:
            with self.assertRaisesRegex(StateError, 'already been resolved'):
                Group(child).check_admission(db, item, 'host-b')

    def handoff(self, relative):
        path = self.primary.directory / 'handoffs' / 'READOUT' / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('# Verified output\n', encoding='utf-8')
        return str(path)


if __name__ == '__main__':
    unittest.main()
