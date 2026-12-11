"""Exercise new batch input, review, handoff and lifecycle contracts without a GPU."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.parse import quote

import archive
from batch_inputs import plan_digest
from harness import batch_power, context, dispatch, hook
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
        plan = self.root / 'plans' / batch_id / 'README.md'
        plan.parent.mkdir(parents=True)
        batch.directory.mkdir()
        plan.write_text('# Science\n\n## Derived\n## Continue\n## Recover\n## Archive\n', encoding='utf-8')
        (batch.directory / 'config.json').write_text(json.dumps(self.config), encoding='utf-8')
        reading = {role: {'always': [{'doc': 'README.md#derived', 'scope': role + '-required'}]}
                   for role in ('code', 'review', 'execute', 'analysis')}
        reading['code']['always'].append({'source': 'hergf/model/state.py', 'symbol': 'PointStore'})
        reading['execute'].update(
            next=[{'doc': 'README.md#continue', 'scope': 'next-required'}],
            resume=[{'doc': 'README.md#recover', 'scope': 'resume-required'}],
            explore=[{'doc': 'README.md#derived', 'scope': 'explore-required'}])
        matrix = {
            'reading': {'archive': {'always': [{'doc': 'README.md#archive', 'scope': 'archive-required'}]}},
            'families': [{'id': exp, 'folder': exp, 'plan': 'README.md#derived', 'items': ['fast'],
                          'allowance': 1, 'reading': reading}],
        }
        (batch.directory / 'matrix.json').write_text(json.dumps(matrix), encoding='utf-8')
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
                       'plan_ref': str(plan), 'plan_sha256': plan_digest(plan),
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
        start_link = quote((self.batch.directory / start).as_posix(), safe='/:')
        self.assertIn(start_link, resume['hookSpecificOutput']['additionalContext'])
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
        self.assertIn('预期信号', context(self.batch, exp='READOUT', role='execute', stage='explore'))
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

    def test_deployment_execution_variants_keep_the_same_model_identity(self):
        self.batch.initialize(self.binding, None)
        source = {'model': '/code/weights/model.pt', 'sha256': 'a' * 64}
        self.prepare('reference', self.baseline, deployment={**source, 'execution_variant': 'conditional'})
        common = dict(exp='READOUT', commit=self.baseline, config=self.config, node='host-a',
                      item='fast', reference='reference')
        registered = self.batch.prepare(identifier='dense', variant='dense', **common,
                                        deployment={**source, 'execution_variant': 'dense-e4'})
        self.assertEqual(json.loads(registered['request'])['deployment']['execution_variant'], 'dense-e4')
        for change in ({'model': '/code/weights/different.pt'}, {'sha256': 'b' * 64}, {'profile_every': 10}):
            with self.assertRaisesRegex(StateError, 'different deployment boundary'):
                self.batch.prepare(identifier='different', variant='different', **common,
                                   deployment={**source, **change, 'execution_variant': 'dense-e4'})

    def test_prepared_same_node_reference_keeps_its_source_until_settlement(self):
        self.batch.initialize(self.binding, None)
        self.prepare('reference', self.baseline, runtime_benchmark=True)
        reference, version = self.run_and_settle('reference', 0)
        self.batch.prepare(identifier='fast', variant='fast', exp='READOUT', commit=self.baseline,
                           config=self.config, node='host-a', item='fast', reference='reference',
                           runtime_benchmark=True)
        with self.batch.db(True) as db:
            attempt = self.batch.attempt(db, reference['lease'])
            self.assertEqual(self.batch.reclaim_reference(db, attempt),
                             'Same-node comparison reference from comparison fast')
        self.run_and_settle('fast', version)
        with self.batch.db(True) as db:
            attempt = self.batch.attempt(db, reference['lease'])
            self.assertIsNone(self.batch.reclaim_reference(db, attempt))

    def test_rejects_changed_plan_and_missing_alias(self):
        binding = {**self.binding, 'plan_sha256': 'f' * 64}
        with self.assertRaisesRegex(ValueError, 'plan_sha256'):
            self.batch.initialize(binding, None)
        self.binding['nodes'][1]['id'] = self.binding['nodes'][0]['id']
        with self.assertRaisesRegex(ValueError, 'distinct id'):
            self.batch.initialize(self.binding, None)

    def return_first_implementation(self):
        owner = self.batch.assign('READOUT', 'code', 'original-code', 0)
        returned = self.batch.handoff('READOUT', 'original-code', owner['version'],
                                      self.handoff(f'implementation/{self.commit}.md'), commit=self.commit)
        review = self.batch.assign('READOUT', 'review', 'review', returned['version'], commit=self.commit)
        return self.batch.handoff('READOUT', 'review', review['version'],
                                  self.handoff(f'review/{self.commit}.md'), commit=self.commit)['version']

    def test_verified_revision_can_prepare_and_claim_without_reviewing_new_sha(self):
        self.batch.initialize(self.binding, None)
        with self.batch.write() as db:
            db.execute('DROP TABLE implementation_delivery')
        version = self.return_first_implementation()
        corrected = '3' * 40
        with self.assertRaisesRegex(StateError, 'no approved independent review'):
            self.prepare('unverified', corrected)
        owner = self.batch.assign('READOUT', 'code', 'original-code', version, commit=self.commit)
        verification = 'Checked the requested shape and configuration cases; 6 passed.'
        completed = self.batch.handoff(
            'READOUT', 'original-code', owner['version'], self.handoff(f'implementation/{corrected}.md'),
            commit=corrected, revision_of=self.commit, verification=verification)
        self.prepare('base', self.baseline)
        _, version = self.run_and_settle('base', completed['version'])
        with patch('harness.Route') as route:
            verify = route.return_value.__enter__.return_value.call
            verify.return_value = {'config': self.config}
            prepared = dispatch(self.batch, 'prepare', {
                'identifier': 'fast', 'exp': 'READOUT', 'item': 'fast', 'reference': 'base',
                'commit': corrected, 'variant': 'fast', 'config': self.config, 'node': 'host-a',
            })
            self.assertEqual(verify.call_args.args[1], 'verify')
            self.assertEqual(verify.call_args.args[2]['commit'], corrected)
        self.assertEqual(prepared['id'], 'fast')
        owner = self.batch.assign('READOUT', 'execute', 'exec', version, comparison='fast')
        run = self.batch.claim('fast', 'host-a', 'exec', owner['version'], {'gpu_idle': True, 'free_bytes': 1000},
                               self.batch.capacity_snapshot('host-a'))
        self.assertEqual(run['commit'], corrected)
        rendered = context(self.batch, session='exec')
        self.assertIn(self.commit, rendered)
        self.assertIn(verification, rendered)
        with self.batch.db(True) as db:
            self.assertFalse(self.batch.has_stage_handoff(db, 'READOUT', 'review', corrected))
            self.assertFalse(self.batch.has_stage_handoff(db, 'READOUT', 'approved', corrected))

    def test_revision_requires_original_implementer_evidence_and_one_return(self):
        self.batch.initialize(self.binding, None)
        version = self.return_first_implementation()
        corrected, another = '3' * 40, '4' * 40
        path = self.handoff(f'implementation/{corrected}.md')
        outsider = self.batch.assign('READOUT', 'code', 'different-code', version)
        with self.assertRaisesRegex(StateError, 'original implementation session'):
            self.batch.handoff('READOUT', 'different-code', outsider['version'], path,
                               commit=corrected, revision_of=self.commit, verification='checks passed')
        returned = self.batch.handoff('READOUT', 'different-code', outsider['version'],
                                      self.handoff('implementation/' + '5' * 40 + '.md'), commit='5' * 40)
        owner = self.batch.assign('READOUT', 'code', 'original-code', returned['version'])
        with self.assertRaisesRegex(StateError, 'verification record'):
            self.batch.handoff('READOUT', 'original-code', owner['version'], path,
                               commit=corrected, revision_of=self.commit, verification='   ')
        accepted = self.batch.handoff('READOUT', 'original-code', owner['version'], path,
                                      commit=corrected, revision_of=self.commit, verification='checks passed')
        owner = self.batch.assign('READOUT', 'code', 'original-code', accepted['version'])
        for parent, error in ((self.commit, 'already has its one revision'),
                              (corrected, 'requires a first review')):
            with self.subTest(parent=parent), self.assertRaisesRegex(StateError, error):
                self.batch.handoff('READOUT', 'original-code', owner['version'],
                                   self.handoff(f'implementation/{another}.md'),
                                   commit=another, revision_of=parent, verification='checks passed')
        with self.assertRaisesRegex(StateError, 'no approved independent review'):
            self.prepare('second-revision', another)


    def test_generated_index_and_context_share_role_material(self):
        preview = dispatch(self.batch, 'render-index', self.binding)['markdown']
        self.assertFalse((self.batch.directory / 'INDEX.md').exists())
        with patch('harness.preflight', return_value={'ready': True, 'hosts': {
                node['id']: {'host': node['id']} for node in self.binding['nodes']}}):
            result = dispatch(self.batch, 'open', self.binding)
        index = Path(result['reading_index'])
        self.assertEqual(index.read_text(encoding='utf-8'), preview)
        first = context(self.batch, role='execute', exp='READOUT')
        self.assertIn('execute-required', preview)
        self.assertIn('execute-required', first)
        self.assertNotIn('analysis-required', first)
        self.assertNotIn('PointStore', first)
        self.assertIn('PointStore', context(self.batch, role='code', exp='READOUT'))
        self.assertIn('archive-required', context(self.batch, role='archive'))
        self.assertIn('next-required', context(self.batch, role='execute', exp='READOUT', stage='next'))
        with patch('harness.preflight') as check:
            self.assertEqual(dispatch(self.batch, 'open', self.binding)['reading_index'], str(index))
            check.assert_not_called()
        self.assertEqual(Path(dispatch(self.batch, 'index', {})['runs']).name, 'runs.tsv')
        self.assertEqual(plan_digest(Path(self.binding['plan_ref'])), self.binding['plan_sha256'])

    def test_index_validation_and_frozen_context(self):
        path = self.batch.directory / 'matrix.json'
        unchanged = path.read_text(encoding='utf-8')
        for role, stage, entries, message in (
            ('execute', 'always', [], r'exec.*always'),
            ('review', 'always', [{'doc': 'README.md#missing'}], r'review.*section'),
            ('analysis', 'resume', [{'doc': '../README.md'}], r'analysis.*relative path'),
            ('execute', 'wrong', [{'doc': 'README.md'}], r'exec.*stages'),
            ('invalid', 'always', [{'doc': 'README.md'}], r'READOUT.*reading'),
            ('code', 'always', [{'source': 'hergf/x.py', 'symbol': ''}], r'code.*symbol'),
        ):
            with self.subTest(role=role, stage=stage, message=message):
                matrix = json.loads(unchanged)
                matrix['families'][0]['reading'].setdefault(role, {})[stage] = entries
                path.write_text(json.dumps(matrix), encoding='utf-8')
                with self.assertRaisesRegex(ValueError, message):
                    dispatch(self.batch, 'render-index', self.binding)
        path.write_text(unchanged, encoding='utf-8')
        self.batch.initialize(self.binding, None)
        self.batch.bind_root('root')
        plan = Path(self.binding['plan_ref'])
        plan.write_text('# site changed\n', encoding='utf-8')
        with self.assertRaisesRegex(StateError, 'frozen plan_sha256'):
            context(self.batch, session='root')
        recovery = hook({'hook_event_name': 'SessionStart', 'source': 'compact', 'session_id': 'root'}, self.root)
        self.assertIn('上下文恢复失败', recovery['hookSpecificOutput']['additionalContext'])

    def test_dispatch_and_resume_pin_commit_attempt_and_reference(self):
        self.batch.initialize(self.binding, None)

        def approve(commit, version):
            owner = self.batch.assign('READOUT', 'code', 'code', version)
            self.batch.handoff('READOUT', 'code', owner['version'],
                               self.handoff(f'implementation/{commit}.md'), commit=commit)
            owner = self.batch.assign('READOUT', 'review', 'review', version + 2, commit=commit)
            self.batch.handoff('READOUT', 'review', owner['version'],
                               self.handoff(f'review/{commit}.md'), commit=commit, approved=True)
            return version + 4

        version = approve(self.commit, 0)
        self.prepare('base', self.baseline)
        ref, version = self.run_and_settle('base', version)
        first_event = {'hook_event_name': 'SubagentStart', 'agent_id': 'exec-new'}
        self.assertIsNone(hook(first_event, self.root))
        self.batch.prepare(identifier='fast', exp='READOUT', item='fast', reference='base',
                           commit=self.commit, variant='fast', config=self.config, node='host-a')
        first, version = self.run_and_settle('fast', version)
        self.assertEqual(first['reference_lease'], ref['lease'])
        newer = '3' * 40
        version = approve(newer, version)
        chosen = context(self.batch, role='execute', exp='READOUT', lease=first['lease'])
        self.assertIn(f"implementation/{self.commit}.md", chosen)
        self.assertNotIn(f"implementation/{newer}.md", chosen)
        self.assertIn("host-a", chosen)
        self.assertIn(first['relative'], chosen)
        self.assertIn(ref['lease'], chosen)
        with self.assertRaisesRegex(StateError, 'different comparison'):
            context(self.batch, role='execute', lease=first['lease'], comparison='base')
        with self.assertRaisesRegex(StateError, 'commit differs'):
            context(self.batch, role='execute', lease=first['lease'], commit=newer)
        with self.assertRaisesRegex(StateError, 'different family'):
            context(self.batch, role='execute', exp='OTHER', lease=first['lease'])
        # A later valid reference attempt must not replace the first attempt's pinned reference.
        node = 'host-a'
        assigned = self.batch.assign('READOUT', 'execute', 'exec', version)
        later_ref = self.batch.claim('base', node, 'exec', assigned['version'],
                                     {'gpu_idle': True, 'free_bytes': 1000},
                                     self.batch.capacity_snapshot(node), rerun=True)
        self.batch.observe(later_ref['lease'], [{'lease': later_ref['lease'], 'seq': 1, 'kind': 'finished'}])
        received = self.batch.handoff('READOUT', 'exec', assigned['version'],
                                      self.handoff('execution/base-a02/finished.md'),
                                      lease=later_ref['lease'], stage='finished')
        analyst = self.batch.assign('READOUT', 'analysis', 'analysis', received['version'],
                                    lease=later_ref['lease'])
        evidence = self.handoff('analysis/base-a02.md')
        self.batch.settle(later_ref['lease'], 'analysis', analyst['version'], 'valid', evidence)
        version = self.batch.handoff('READOUT', 'analysis', analyst['version'], evidence,
                                     lease=later_ref['lease'])['version']
        self.assertNotIn(later_ref['lease'], context(self.batch, role='execute', lease=first['lease']))

        slot = self.batch.assign('READOUT', 'execute', 'exec-new', version, stage='explore',
                                 comparison='fast', prior_lease=first['lease'], task='区分缓存瓶颈')
        start = hook(first_event, self.root)['hookSpecificOutput']['additionalContext']
        self.assertIn('explore-required', start)
        self.assertIn('区分缓存瓶颈', start)
        self.assertIn('analysis/fast-a01.md', start)
        retry = self.batch.claim('fast', node, 'exec-new', slot['version'], {'gpu_idle': True, 'free_bytes': 1000},
                                 self.batch.capacity_snapshot(node), rerun=True)
        self.assertEqual(retry['reference_lease'], later_ref['lease'])
        event = {'hook_event_name': 'SessionStart', 'source': 'compact', 'session_id': 'exec-new'}
        resume = hook(event, self.root)['hookSpecificOutput']['additionalContext']
        for item in (first['lease'], retry['lease'], later_ref['lease'], 'resume-required',
                     'explore-required', 'analysis/fast-a01.md', 'reconcile'):
            self.assertIn(item, resume)
        self.assertNotIn('execution/fast-a01/finished.md', resume)
        self.batch.observe(retry['lease'], [{'lease': retry['lease'], 'seq': 1, 'kind': 'finished'}])
        self.batch.handoff('READOUT', 'exec-new', slot['version'], self.handoff('execution/fast-a02/finished.md'),
                           lease=retry['lease'], stage='finished')
        self.assertIn('写入权已转交', context(self.batch, session='exec-new'))
        self.batch.bind_archive('archivist', lease=first['lease'])
        archive_context = context(self.batch, session='archivist')
        for item in ('archive-required', first['lease'], 'execution/fast-a01/finished.md', '归档回执　未登记'):
            self.assertIn(item, archive_context)
        self.assertNotIn('execution/fast-a02/finished.md', archive_context)
