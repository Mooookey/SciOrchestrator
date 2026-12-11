from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from batch_inputs import node_inputs
from harness import dispatch, pooled_power
from pool import Pool
from state import StateError
import test_batch_v2


class ResourcePoolTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.config = {'seed': 17, 'data': {'root': '/data/synthetic'}, 'eval': {}}
        self.baseline = '1' * 40
        self.pool = Pool(self.root)

    def create(self, number, count, *, open_cli=False):
        name = f'20261209-1000{number:02d}'
        batch, binding = test_batch_v2.BatchV2.make_batch(self, name, 'READOUT', self.baseline)
        binding['nodes'] = [self.node(binding['nodes'][0], index, name) for index in range(count)]
        if open_cli:
            with patch('harness.verify_node', side_effect=lambda binding, n, *_: {'host': n['id']}):
                dispatch(batch, 'open', binding)
        else:
            batch.initialize(binding, None)
        return batch, binding

    def node(self, template, index, name):
        identity = f'host-{index}'
        return {**template, **dict.fromkeys(('id', 'route', 'console_instance', 'transfer_instance'), identity),
                'root': '/runs/' + name}

    def enroll(self, batch):
        return dispatch(batch, 'pool-migrate', {})

    def ready(self, batch, name, nodes):
        for node in nodes:
            batch.prepare(identifier=name, exp='READOUT', item=None, reference=None, config=self.config,
                          node=node, commit=self.baseline, variant=name)
        session = 'exec-' + name
        batch.assign('READOUT', 'execute', session, 0)
        return {'identifier': name, 'session': session, 'version': 1}

    @staticmethod
    def observations(binding, unavailable=()):
        return [{'node': node['id'], 'host': node['id'], 'ok': node['id'] not in unavailable,
                 'gpu_count': 1, 'gpu_idle': True, 'free_bytes': 10000}
                for node in binding['nodes']]

    def test_one_to_ten_open_and_limit(self):
        one, binding = self.create(1, 1, open_cli=True)
        ten, _ = self.create(2, 10, open_cli=True)
        self.assertEqual(len(ten.binding()['nodes']), 10)
        with self.assertRaisesRegex(StateError, 'at most 10'):
            dispatch(one, 'add-node', {'node': self.node(binding['nodes'][0], 10, one.directory.name)})
        with self.assertRaises(ValueError):
            node_inputs([])
        with self.assertRaises(ValueError):
            node_inputs([self.node(binding['nodes'][0], i, one.directory.name) for i in range(11)])

    def test_admission_draining_and_reactivation(self):
        first, binding = self.create(1, 1)
        second, _ = self.create(2, 1)
        self.enroll(first)
        candidate = self.node(binding['nodes'][0], 1, first.directory.name)

        def verify(current, node, *_):
            if current['batch'] == second.directory.name:
                raise StateError('No matching input yet')
            return {'host': node['id']}

        with patch('harness.verify_node', side_effect=verify):
            added = dispatch(first, 'add-node', {'node': candidate})
        self.assertIn(second.directory.name, added['failures'])
        self.assertEqual(len(first.binding()['nodes']), 2)
        self.assertEqual(len(second.binding()['nodes']), 1)
        claim = self.ready(first, 'first', ['host-1'])
        with patch('harness.probe_nodes', side_effect=self.observations):
            lease = dispatch(first, 'claim', claim)['lease']
        self.assertEqual(dispatch(first, 'remove-node', {'node': 'host-1'})['state'], 'draining')
        self.assertEqual(first.run_request(lease)[1]['id'], 'host-1')
        with patch('harness.probe_nodes', side_effect=self.observations):
            with self.assertRaisesRegex(StateError, 'draining'):
                dispatch(first, 'claim', claim)
        with patch('harness.verify_node', side_effect=lambda binding, n, *_: {'host': n['id']}):
            dispatch(first, 'add-node', {'node': candidate})
        self.assertEqual(len(second.binding()['nodes']), 2)
        self.assertEqual(first.run_request(lease)[1]['pool_state'], 'active')

    def test_cross_batch_lease_and_offline_fallback(self):
        first, _ = self.create(1, 2)
        second, _ = self.create(2, 2)
        self.enroll(first)
        claim = self.ready(first, 'first', ['host-0', 'host-1'])
        other = self.ready(second, 'second', ['host-1'])
        barrier = Barrier(2)

        def finish(batch, request):
            barrier.wait()
            try:
                return dispatch(batch, 'claim', request)
            except StateError as error:
                return str(error)

        with patch('harness.probe_nodes', side_effect=lambda b: self.observations(b, ['host-0'])):
            with ThreadPoolExecutor(2) as threads:
                requests = [threads.submit(finish, first, claim), threads.submit(finish, second, other)]
                results = [future.result(timeout=10) for future in requests]
        leases = [result for result in results if isinstance(result, dict)]
        self.assertEqual([lease['node'] for lease in leases], ['host-1'])
        self.assertTrue(any('occupied' in result for result in results if isinstance(result, str)))

    def test_auto_placement_preserves_a_same_node_reference(self):
        first, _ = self.create(1, 2)
        self.enroll(first)
        reference = self.ready(first, 'reference', ['host-0'])
        with patch('harness.probe_nodes', side_effect=self.observations):
            lease = dispatch(first, 'claim', reference)['lease']
        with first.write() as db:
            db.execute("UPDATE attempt SET phase='finished',verdict='valid' WHERE lease=?", (lease,))
            db.execute("UPDATE comparison SET valid=1 WHERE id='reference'")
        for node in ('host-0', 'host-1'):
            first.prepare(identifier='variant', exp='READOUT', item='fast', reference='reference',
                          config=self.config, node=node, commit=self.baseline, variant='variant')
        with patch('harness.probe_nodes', side_effect=lambda b: self.observations(b, ['host-0'])):
            with self.assertRaisesRegex(StateError, 'Matching reference'):
                dispatch(first, 'claim', {**reference, 'identifier': 'variant'})
        with self.pool.locked() as db:
            self.pool.pin_host(db, first.binding()['nodes'][0], 'hostname-after-restart')

    def test_pool_power_snapshot_recovers_partial_shutdown(self):
        first, _ = self.create(1, 2)
        second, _ = self.create(2, 2)
        self.enroll(first)
        with self.assertRaisesRegex(StateError, 'settlement'):
            pooled_power(self.pool, first, 'cpu')
        for batch in (first, second):
            with batch.write() as state:
                state.execute("UPDATE item SET outcome='inapplicable'")
        with patch('harness.probe_nodes', side_effect=self.observations), patch(
                'harness.archive.panel_request', side_effect=lambda node, _, action, **kw:
                None if node['id'] == 'host-1' else {'ok': True}):
            first_pass = pooled_power(self.pool, first, 'cpu')
        self.assertEqual(first_pass['nodes'], {'host-0': 'stopped'})
        with self.pool.locked() as db:
            power = self.pool.power(db)
            self.assertEqual(power['participants'], ['host-0', 'host-1'])
        self.pool.record_power('cpu', 'host-0', 'cpu')
        self.pool.record_power('cpu', 'host-1', 'cpu')
        with patch('harness.archive.panel_request', side_effect=lambda node, *a, **kw:
                   {'ok': True} if node['id'] == 'host-0' else None):
            self.assertFalse(pooled_power(self.pool, second, 'off')['complete'])
        with self.assertRaisesRegex(StateError, 'all participants'):
            dispatch(second, 'close', {})
        with patch('harness.archive.panel_request', return_value={'ok': True}) as confirm:
            self.assertTrue(pooled_power(self.pool, first, 'off')['complete'])
            self.assertEqual([call.args[0]['id'] for call in confirm.call_args_list], ['host-1'])
