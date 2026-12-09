"""Non-GPU regressions for dispatch, recovery, receipts and compact context."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

import archive
from harness import BATCHES, dispatch, hook, release
from remote import RemoteError, launcher_for
from state import BASELINE, Batch, StateError

LEGACY_CARDS = BATCHES / '20261128-204303' / 'guidance' / 'harness' / 'experiments'


class Dispatch(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.batch = Batch(self.root / '20261128-200000')
        self.batch.directory.mkdir()
        self.config = {'seed': 0, 'data': {'root': '/data/cut_roasted_beef'}, 'eval': {'lpips': True}}
        (self.batch.directory / 'config.json').write_text(json.dumps(self.config), encoding='utf-8')
        (self.batch.directory / 'handoff.md').write_text('observed result', encoding='utf-8')
        self.node = {'id': 'node', 'enabled': True, 'gpu': 0,
                     'expected_bytes': 100, 'package_bytes': 200, 'reserve_bytes': 20,
                     'transfer_instance': 'test', 'root': '/runner', 'route': 'test-route', 'gpu_uuid': 'gpu1'}
        self.binding = {'batch': self.batch.directory.name, 'baseline': BASELINE, 'input': {'id': 'test'},
                        'source_remote': 'test', 'nodes': [self.node], 'seed': 0, 'scene': 'cut_roasted_beef',
                        'scene_root': self.config['data']['root'], 'plan': 'handoff.md', 'config': 'config.json',
                        'evaluation': self.config['eval']}
        self.batch.initialize(self.binding, LEGACY_CARDS)
        self.prepare('EXP16', 'LF0')
        self.prepare('EXP16', 'LF1', item='LF1', reference='LF0')
        self.prepare('EXP01', 'A0')
        self.executors = {'EXP01': 'execute-one', 'EXP16': 'execute-sixteen'}
        for exp, session in self.executors.items():
            self.batch.assign(exp, 'execute', session, 0)

    def prepare(self, exp, name, item=None, reference=None, **options):
        self.batch.prepare(identifier=name, exp=exp, item=item, reference=reference,
                           commit=BASELINE, variant=name, config=self.config, **options)

    def claim(self, name, exp='EXP16', free=1_000, version=1, node='node', **options):
        return self.batch.claim(name, node, self.executors[exp], version,
                                {'gpu_idle': True, 'free_bytes': free},
                                self.batch.capacity_snapshot(node), **options)

    def event(self, request, seq, kind):
        return {'lease': request['lease'], 'seq': seq, 'kind': kind}

    def settle_attempt(self, run, verdict='valid', version=1):
        exp = run['exp']
        session = f'analysis-{exp}'
        self.batch.handoff(exp, self.executors[exp], version, 'handoff.md')
        self.batch.assign(exp, 'analysis', session, version + 1)
        self.batch.settle(run['lease'], session, version + 2, verdict, 'handoff.md')
        self.batch.handoff(exp, session, version + 2, 'handoff.md')
        self.batch.assign(exp, 'execute', self.executors[exp], version + 3)

    def finish_reference(self):
        run = self.claim('LF0')
        self.batch.observe(run['lease'], [self.event(run, 1, 'started'), self.event(run, 2, 'finished')])
        self.settle_attempt(run)
        return run

    def package(self, run):
        return archive.package_facts({'relative': run['relative'], 'source': '/out/run.tar',
                                      'name': 'run.tar', 'size': 300, 'sha256': 'b' * 64}, self.node)

    def acknowledge(self, run):
        facts = self.package(run)
        receipt = dict(facts, local_file='local.tar', drive_folder='folder-id', stage='done')
        self.batch.archive(run['lease'], facts, receipt)
        return facts, receipt

    def test_authorization_and_space(self):
        with self.assertRaisesRegex(StateError, 'user instructions'):
            self.prepare('EXP11', 'RB0')
        with self.assertRaisesRegex(StateError, 'unauthorized'):
            self.prepare('EXP16', 'other', item='LF6', reference='LF0')
        with self.assertRaisesRegex(StateError, 'Matching reference'):
            self.claim('LF1')
        with self.assertRaisesRegex(StateError, 'Insufficient space'):
            self.claim('LF0', free=319)
        self.assertEqual(self.batch.status('EXP16')['attempts'], [])

    def test_claim_can_raise_forecast_without_repreparing(self):
        with self.assertRaisesRegex(StateError, 'expected_bytes must be an integer'):
            self.claim('LF0', expected_bytes=99)
        with self.assertRaisesRegex(StateError, 'required=420'):
            self.claim('LF0', free=419, expected_bytes=150, package_bytes=250)
        run = self.claim('LF0', free=420, expected_bytes=150, package_bytes=250)
        lease = run['lease']
        self.assertEqual((run['expected_bytes'], run['package_bytes']), (150, 250))
        self.batch.observe(lease, [self.event(run, 1, 'evaluation_needed')])
        with self.assertRaisesRegex(StateError, 'required=420'):
            self.claim('LF0', free=419, retry_evaluation=lease)
        retry = self.claim('LF0', free=420, retry_evaluation=lease)
        self.assertEqual((retry['lease'], retry['package_bytes']), (lease, 250))
        self.batch.observe(lease, [self.event(run, 2, 'finished')])
        with self.assertRaisesRegex(StateError, 'pending=250'):
            self.claim('A0', 'EXP01', free=569)

    def test_prepare_can_calibrate_a_short_window_below_node_defaults(self):
        with self.assertRaisesRegex(StateError, 'package_bytes must be a positive integer'):
            self.prepare('EXP16', 'invalid-window', stop_after=5, expected_bytes=65, package_bytes=0)
        self.prepare('EXP16', 'short-window', stop_after=5, expected_bytes=65, package_bytes=50)
        with self.assertRaisesRegex(StateError, 'required=135'):
            self.claim('short-window', free=134)
        with self.assertRaisesRegex(StateError, 'expected_bytes must be an integer'):
            self.claim('short-window', free=135, expected_bytes=64)
        run = self.claim('short-window', free=135)
        self.assertEqual((run['expected_bytes'], run['package_bytes']), (65, 50))
        self.batch.observe(run['lease'], [self.event(run, 1, 'finished')])
        with self.assertRaisesRegex(StateError, 'pending=50'):
            self.claim('A0', 'EXP01', free=369)

    def test_prepare_can_replace_only_an_unstarted_comparison_with_expected_commit(self):
        config = dict(self.config, telemetry={'rolling_resume': True})
        update = dict(identifier='LF1', exp='EXP16', item='LF1', variant='LF1', reference='LF0',
                      config=config, commit='a' * 40)
        with self.assertRaisesRegex(StateError, 'expected previous commit'):
            self.batch.prepare(**update, previous_commit='b' * 40)
        self.batch.prepare(**update, previous_commit=BASELINE)
        self.batch.prepare(**update, previous_commit=BASELINE)
        self.finish_reference()
        run = self.claim('LF1', version=5)
        self.assertEqual((run['commit'], run['config']['telemetry']['rolling_resume']), ('a' * 40, True))
        with self.assertRaisesRegex(StateError, 'with an attempt'):
            self.batch.prepare(**(update | {'commit': 'c' * 40}), previous_commit='a' * 40)

    def test_racing_claim_and_disconnect(self):
        wait = Barrier(2)

        def race(name, exp):
            wait.wait(timeout=5)
            try:
                return self.claim(name, exp)
            except StateError:
                return None

        with ThreadPoolExecutor(max_workers=2) as workers:
            futures = [workers.submit(race, name, exp) for name, exp in [('LF0', 'EXP16'), ('A0', 'EXP01')]]
            results = [future.result(timeout=10) for future in futures]
        winners = [row for row in results if row]
        self.assertEqual(len(winners), 1)
        run = winners[0]
        self.batch.observe(run['lease'], [self.event(run, 1, 'started')])
        self.batch.observe(run['lease'], [], reachable=False)
        with self.assertRaisesRegex(StateError, 'occupied'):
            self.claim('LF0')
        current = Batch(self.batch.directory).observe(run['lease'], [], runner_status='running')
        self.assertEqual((current['phase'], current['sequence']), ('running', 1))
        self.batch.observe(run['lease'], [self.event(run, 2, 'finished')])
        loser = ('A0', 'EXP01') if run['exp'] == 'EXP16' else ('LF0', 'EXP16')
        self.claim(*loser)

    def test_evaluation_recovery_and_exactly_once_settlement(self):
        self.finish_reference()
        self.assertEqual(self.batch.status('EXP16')['families'][0]['used'], 0)
        run = self.claim('LF1', version=5)
        self.batch.observe(run['lease'], [self.event(run, 1, 'started'), self.event(run, 2, 'evaluation_needed')])
        retry = self.claim('LF1', free=520, version=5, retry_evaluation=run['lease'])
        self.assertEqual((retry['attempt'], retry['lease'], retry['retry_evaluation']), (1, run['lease'], True))
        events = [self.event(run, 3, 'started'), self.event(run, 4, 'finished')]
        for _ in range(2):
            self.batch.observe(run['lease'], events)
        self.batch.handoff('EXP16', 'execute-sixteen', 5, 'handoff.md')
        with self.assertRaisesRegex(StateError, 'fresh session'):
            self.batch.assign('EXP16', 'analysis', 'execute-sixteen', 6)
        self.batch.assign('EXP16', 'analysis', 'analysis-sixteen', 6)
        for _ in range(2):
            self.batch.settle(run['lease'], 'analysis-sixteen', 7, 'valid', 'handoff.md')
        state = self.batch.status('EXP16')['families'][0]
        self.assertEqual((state['used'], state['reserved']), (1, 0))

    def test_failed_training_resume_keeps_comparison_and_uses_new_lease(self):
        reference = self.finish_reference()
        first = self.claim('LF1', version=5)
        self.batch.observe(first['lease'], [self.event(first, 1, 'started'),
                          dict(self.event(first, 2, 'failed'), stage='train')])
        with self.assertRaisesRegex(StateError, 'Prior attempt'):
            self.claim('LF1', version=5, resume_failed=first['lease'])
        self.settle_attempt(first, verdict='failed', version=5)
        with self.assertRaisesRegex(StateError, 'settled failed training attempt'):
            self.claim('LF1', version=9, resume_failed=reference['lease'])
        resumed = self.claim('LF1', version=9, resume_failed=first['lease'])
        self.assertEqual((resumed['comparison'], resumed['attempt'], resumed['resume_lease'],
                          resumed['resume_relative'], resumed['commit'], resumed['config']),
                         ('LF1', 2, first['lease'], first['relative'], first['commit'], first['config']))
        self.assertNotEqual(resumed['lease'], first['lease'])
        self.batch.observe(resumed['lease'], [self.event(resumed, 1, 'finished')])
        self.settle_attempt(resumed, version=9)
        state = self.batch.status('EXP16')['families'][0]
        self.assertEqual((state['used'], state['reserved']), (1, 0))

    def test_failed_training_repair_requires_explicit_matching_source(self):
        self.finish_reference()
        first = self.claim('LF1', version=5)
        self.batch.observe(first['lease'], [dict(self.event(first, 1, 'failed'), stage='train')])
        self.settle_attempt(first, verdict='failed', version=5)
        repaired_commit = 'a' * 40
        self.batch.prepare(identifier='qualification-repair', exp='EXP16', item='LF1',
                           reference='LF0', commit=repaired_commit, variant='lf1-repair',
                           config=self.config)
        with self.assertRaisesRegex(StateError, 'explicit source commit'):
            self.claim('qualification-repair', version=9, resume_failed=first['lease'])
        recovered = self.claim('qualification-repair', version=9, resume_failed=first['lease'],
                               resume_source_commit=first['commit'])
        self.assertEqual((recovered['commit'], recovered['resume_source_commit'],
                          recovered['resume_lease'], recovered['resume_relative']),
                         (repaired_commit, first['commit'], first['lease'], first['relative']))

    def test_failed_zero_item_reference_can_repair_its_commit_without_rebinding_dependents(self):
        first = self.claim('LF0')
        self.batch.observe(first['lease'], [dict(self.event(first, 1, 'failed'), stage='train')])
        updated = dict(identifier='LF0', exp='EXP16', item=None, reference=None, variant='LF0',
                       commit='a' * 40, config=self.config, previous_commit=BASELINE, repair_failed=first['lease'])
        with self.assertRaisesRegex(StateError, 'settled failed attempts'):
            self.batch.prepare(**updated)
        self.settle_attempt(first, verdict='failed')
        with self.assertRaisesRegex(StateError, 'retain the prepared comparison inputs'):
            self.batch.prepare(**updated, stop_after=3000)
        self.batch.prepare(**updated)
        with self.assertRaisesRegex(StateError, 'requires its failed training lease'):
            self.claim('LF0', version=5)
        with self.assertRaisesRegex(StateError, 'explicit source commit'):
            self.claim('LF0', version=5, resume_failed=first['lease'])
        repaired = self.claim('LF0', version=5, resume_failed=first['lease'], resume_source_commit=BASELINE)
        self.assertEqual((repaired['comparison'], repaired['item'], repaired['attempt'], repaired['resume_relative'],
                          repaired['resume_source_commit'], repaired['commit']),
                         ('LF0', None, 2, first['relative'], BASELINE, 'a' * 40))
        self.batch.observe(repaired['lease'], [self.event(repaired, 1, 'finished')])
        self.settle_attempt(repaired, version=5)
        self.assertEqual(self.claim('LF1', version=9)['comparison'], 'LF1')

    def test_archive_before_done_and_content_conflict(self):
        run = self.claim('LF0')
        facts, receipt = self.acknowledge(run)
        self.batch.observe(run['lease'], [self.event(run, 1, 'finished')])
        self.batch.archive(run['lease'], facts, receipt)
        recovered = Batch(self.batch.directory).transfers()[0]
        self.assertEqual(recovered, (run['lease'], facts, receipt))
        with self.assertRaisesRegex(StateError, 'different content'):
            self.batch.archive(run['lease'], archive.package_facts(dict(facts, sha256='a' * 64), self.node))

    def test_claim_refreshes_disk_probe_when_sealing_races(self):
        run = self.finish_reference()
        with self.assertRaisesRegex(StateError, 'required=520'):
            self.claim('A0', 'EXP01', free=519)

        with patch('harness.Route'), patch('harness.inventory') as probe:
            def probe_then_refresh(*_):
                if probe.call_count == 1:
                    self.batch.archive(run['lease'], self.package(run))
                    return {'gpu_idle': True, 'free_bytes': 550}
                return {'gpu_idle': True, 'free_bytes': 319}

            probe.side_effect = probe_then_refresh
            with self.assertRaisesRegex(StateError, 'available=319, required=320'):
                dispatch(self.batch, 'claim', {'identifier': 'A0', 'session': self.executors['EXP01'], 'version': 1})
            self.assertEqual(probe.call_count, 2)
        self.assertEqual(self.batch.status('EXP01')['attempts'], [])

    def test_reclaim_requires_receipts_and_settlement_then_resumes_after_disconnect(self):
        run = self.claim('LF0')
        lease = run['lease']
        self.batch.observe(lease, [self.event(run, 1, 'finished')])

        def reclaim_state():
            return Batch(self.batch.directory).status('EXP16')['attempts'][0]['reclaim_state']

        self.assertEqual(reclaim_state(), 'awaiting_receipt')
        with self.assertRaisesRegex(StateError, 'completed archive receipt'):
            release(self.batch, lease)
        facts, receipt = self.acknowledge(run)
        self.assertEqual(reclaim_state(), 'awaiting_settlement')
        with patch('harness.archive.inspect', return_value={'receipt': receipt}), patch('harness.Route') as route:
            with self.assertRaisesRegex(StateError, 'independent settlement'):
                release(self.batch, lease)
            route.assert_not_called()
            self.settle_attempt(run)
            self.assertEqual(reclaim_state(), 'ready')
            with self.assertRaisesRegex(StateError, 'reclamations=1'):
                self.batch.close()

            confirmed = {'released': True, 'relative': facts['relative'], 'receipt': facts['id']}
            remote = route.return_value.__enter__.return_value
            remote.call.side_effect = [RemoteError('Disconnected'), dict(confirmed, receipt='other'),
                                       confirmed, confirmed]
            with self.assertRaisesRegex(RemoteError, 'Disconnected'):
                release(self.batch, lease)
            self.assertEqual(reclaim_state(), 'release_pending')
            with self.assertRaisesRegex(StateError, 'reclamations=1'):
                self.batch.close()
            with self.assertRaisesRegex(StateError, 'did not confirm reclamation'):
                release(self.batch, lease)
            self.assertEqual(reclaim_state(), 'release_pending')
            with self.assertRaisesRegex(StateError, 'Insufficient space'):
                self.claim('A0', 'EXP01', free=319)
            for _ in range(2):
                self.assertEqual(release(self.batch, lease), confirmed)
            self.assertEqual(reclaim_state(), 'released')
        self.assertEqual(self.claim('A0', 'EXP01', free=320)['comparison'], 'A0')

    def test_reclaim_protects_prepared_and_inflight_resume(self):
        source = self.finish_reference()
        lease = source['lease']
        self.acknowledge(source)
        self.prepare('EXP01', 'resume-source', resume_lease=lease)
        with self.assertRaisesRegex(StateError, 'Resume reference from comparison resume-source'):
            self.batch.reclaim(lease)
        row = self.batch.status('EXP16')['attempts'][0]
        self.assertEqual(row['reclaim_state'], 'retained')
        self.assertIn('resume-source', row['reclaim_reason'])

        run = self.claim('resume-source', 'EXP01')
        self.batch.observe(run['lease'], [self.event(run, 1, 'finished')])
        self.settle_attempt(run)
        rerun = self.claim('resume-source', 'EXP01', version=5, rerun=True)
        with self.assertRaisesRegex(StateError, rerun['lease']):
            self.batch.reclaim(lease)
        self.batch.observe(rerun['lease'], [self.event(rerun, 1, 'evaluation_needed')])
        with self.assertRaisesRegex(StateError, rerun['lease']):
            self.batch.reclaim(lease)
        self.batch.observe(rerun['lease'], [self.event(rerun, 2, 'finished')])
        self.settle_attempt(rerun, version=5)
        self.batch.reclaim(lease)
        with self.assertRaisesRegex(StateError, 'Resume source is being reclaimed'):
            self.claim('resume-source', 'EXP01', version=9, rerun=True)

    def test_reclaim_protects_prepared_deployment(self):
        source = self.finish_reference()
        lease = source['lease']
        self.acknowledge(source)
        self.prepare('EXP20', 'deployment', deployment={
            'model': f"/runner/runs/{source['relative']}/model.pt", 'sha256': 'a' * 64})
        with self.assertRaisesRegex(StateError, 'Deployment reference from comparison deployment'):
            self.batch.reclaim(lease)

    def test_finished_invalid_requires_archive_but_failed_does_not(self):
        run = self.claim('LF0')
        self.batch.observe(run['lease'], [self.event(run, 1, 'finished')])
        self.settle_attempt(run, 'invalid')
        failed = self.claim('A0', 'EXP01')
        self.batch.observe(failed['lease'], [self.event(failed, 1, 'failed')])
        self.settle_attempt(failed, 'failed')
        with self.assertRaisesRegex(StateError, 'Only a finished run'):
            dispatch(self.batch, 'submit-archive', {'lease': failed['lease']})
        with self.assertRaisesRegex(StateError, 'archives=1'):
            self.batch.close()
        self.acknowledge(run)
        with self.assertRaisesRegex(StateError, 'archives=0, .*reclamations=1'):
            self.batch.close()

        no_evaluation = self.claim('A0', 'EXP01', version=5)
        self.batch.observe(no_evaluation['lease'], [self.event(no_evaluation, 1, 'evaluation_needed')])
        self.assertIn(no_evaluation['lease'], self.batch.capacity_snapshot('node')[1])
        self.settle_attempt(no_evaluation, 'failed', version=5)
        self.assertNotIn(no_evaluation['lease'], self.batch.capacity_snapshot('node')[1])

    def test_hook_uses_exact_session_and_durable_handoff(self):
        self.batch.bind_root('root-id')
        self.batch.handoff('EXP16', 'execute-sixteen', 1, 'handoff.md')
        self.batch.assign('EXP16', 'analysis', 'analysis-sixteen', 2)
        compact = hook({'hook_event_name': 'SessionStart', 'source': 'compact',
                        'session_id': 'root-id'}, self.root)
        self.assertIn('state.sqlite3', compact['hookSpecificOutput']['additionalContext'])
        subagent = hook({'hook_event_name': 'SubagentStart', 'session_id': 'root-id',
                         'agent_id': 'analysis-sixteen'}, self.root)
        text = subagent['hookSpecificOutput']['additionalContext']
        self.assertIn('EXP16', text)
        self.assertIn('handoff.md', text)
        self.assertIsNone(hook({'hook_event_name': 'SubagentStart', 'session_id': 'root-id',
                                'agent_id': 'unrelated'}, self.root))

    def test_existing_batch_is_idempotent_and_unfinished_batch_cannot_close(self):
        self.batch.initialize(self.binding, LEGACY_CARDS)
        with self.assertRaisesRegex(StateError, 'Pending items=73'):
            self.batch.close()

    def add_peer(self):
        peer = dict(self.node, id='node2', gpu_uuid='gpu2', route='test-route2', transfer_instance='peer')
        self.batch.add_node(peer)
        self.batch.add_node(peer)
        return peer

    def test_parallel_nodes_require_local_preparation_and_isolate_disk_and_disconnect(self):
        self.add_peer()
        with self.assertRaisesRegex(StateError, 'prepared on the selected node'):
            self.claim('A0', 'EXP01', node='node2')
        self.prepare('EXP01', 'A0', node='node2')
        with self.assertRaisesRegex(StateError, 'Insufficient space on node2'):
            self.claim('A0', 'EXP01', node='node2', free=319)
        ready = Barrier(2)

        def run(name, exp, node):
            ready.wait(timeout=5)
            return self.claim(name, exp, node=node, free=320)

        with ThreadPoolExecutor(max_workers=2) as pool:
            one = pool.submit(run, 'LF0', 'EXP16', 'node')
            two = pool.submit(run, 'A0', 'EXP01', 'node2')
            first, second = one.result(timeout=10), two.result(timeout=10)
        self.batch.observe(first['lease'], [], reachable=False)
        self.batch.observe(second['lease'], [self.event(second, 1, 'finished')])
        self.assertEqual([a['phase'] for a in self.batch.status()['attempts'] if a['node'] == 'node'], ['unknown'])
        self.assertEqual(self.batch.run_request(second['lease'])[1]['transfer_instance'], 'peer')
        self.assertEqual({a['node'] for a in self.batch.status()['attempts']}, {'node', 'node2'})

    def test_reference_on_other_gpu_cannot_authorize_variant(self):
        self.finish_reference()
        self.add_peer()
        self.prepare('EXP16', 'LF1', item='LF1', reference='LF0', node='node2')
        with self.assertRaisesRegex(StateError, 'Matching reference'):
            self.claim('LF1', version=5, node='node2')
        comparison = self.batch.status('EXP16')['families'][0]['comparisons'][1]
        self.assertEqual(comparison['prepared_nodes'], ['node', 'node2'])
        self.assertEqual(comparison['reference_nodes'], ['node'])

    def test_probe_all_reports_only_failed_node_as_unavailable(self):
        self.add_peer()

        def read(_, node):
            if node['id'] == 'node2':
                raise RemoteError('offline')
            return {'node': node['id'], 'gpu_idle': True}

        with patch('harness.Route'), patch('harness.inventory', side_effect=read):
            probes = dispatch(self.batch, 'probe', {'all': True})['nodes']
        self.assertEqual([(n['node'], n['ok']) for n in probes], [('node', True), ('node2', False)])

    def test_peer_release_uses_original_route_and_queue(self):
        peer = dict(self.node, id='node2', gpu_uuid='gpu2', route='test-route2', transfer_instance='peer',
                    transfer_state='/root/.local/state/research-transfer-node2')
        self.batch.add_node(peer)
        self.prepare('EXP01', 'A0', node='node2')
        run = self.claim('A0', 'EXP01', node='node2')
        self.batch.observe(run['lease'], [self.event(run, 1, 'finished')])
        self.settle_attempt(run)
        facts = archive.package_facts(self.package(run), peer)
        receipt = dict(facts, local_file='peer.tar', drive_folder='folder-id', stage='done')
        self.batch.archive(run['lease'], facts, receipt)
        with patch('harness.archive.inspect', return_value={'receipt': receipt}), patch('harness.Route') as route:
            remote = route.return_value.__enter__.return_value
            remote.call.return_value = {'released': True, 'relative': facts['relative'], 'receipt': facts['id']}
            release(self.batch, run['lease'])
            route.assert_called_once_with('test-route2')
            request = remote.call.call_args.args[2]
            self.assertEqual(request['transfer_state'], peer['transfer_state'])
            self.assertEqual(request['receipt']['instance'], 'peer')

    def test_existing_comparisons_migrate_to_the_original_node(self):
        with self.batch.write() as db:
            db.execute('DROP TABLE comparison_node')
        self.add_peer()
        self.assertEqual(self.batch.status('EXP16')['families'][0]['comparisons'][0]['prepared_nodes'], ['node'])

    def test_router_read_includes_new_wal_values(self):
        router = self.root / 'router.sqlite3'
        db = sqlite3.connect(router)
        self.addCleanup(db.close)
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('CREATE TABLE servers(name,command,args)')
        db.execute("INSERT INTO servers VALUES ('node2','old','[]')")
        db.commit()
        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        db.execute("UPDATE servers SET command='new' WHERE name='node2'")
        db.commit()
        self.assertEqual(launcher_for(router, 'node2'), ('new', '[]'))

    @unittest.skipUnless(os.name == 'nt', 'Windows filesystem notifications')
    def test_archive_queue_wakes_on_windows_file_change(self):
        with archive.queue_change(self.root) as changed:
            self.assertFalse(changed(0))
            (self.root / 'worker.wake').touch()
            self.assertTrue(changed(2))


if __name__ == '__main__':
    unittest.main()
