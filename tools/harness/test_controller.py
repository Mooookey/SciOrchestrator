"""Controller behavior with isolated SQLite ledgers and a runner protocol fixture."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Condition, Thread
import unittest
from unittest.mock import patch

from controller import Controller, dispatch_controller, report, workspace_lock
import orchestrator
from scheduler import Scheduler, ScheduleError
from snapshot import export, restore


SHA = 'a' * 40


class RunnerFixture:
    def __init__(self):
        self.condition = Condition()
        self.events = {}
        self.starts = Counter()
        self.watch = set()
        self.offline = set()
        self.lose_start_reply = False
        self.lose_start_request = False
        self.reject_start = False

    def rpc(self, host, config, action, request, timeout):
        lease, cursor = request['lease'], request.get('after', 0)
        with self.condition:
            if lease in self.offline:
                raise orchestrator.RemoteError('fixture disconnected')
            if action == 'start':
                self.starts[lease] += 1
                if self.lose_start_request:
                    self.lose_start_request = False
                    raise orchestrator.RemoteError('start never reached the runner')
                if self.reject_start:
                    raise orchestrator.RunnerError('fixture refused startup')
                if lease not in self.events:
                    self.event(lease, 'started', output='/runs/' + lease)
                if self.lose_start_reply:
                    self.lose_start_reply = False
                    raise orchestrator.RemoteError('start reply lost')
            if action == 'wait':
                self.watch.add(lease)
                self.condition.notify_all()
                self.condition.wait_for(lambda: len(self.events.get(lease, [])) > cursor or lease in self.offline,
                                        timeout=.5)
            if lease in self.offline:
                raise orchestrator.RemoteError('fixture disconnected')
            events = self.events.get(lease, [])
            status = events[-1]['kind'] if events else 'not_started'
            return {'status': 'running' if status in ('started', 'stage') else status, 'events': events[cursor:]}

    def event(self, lease, kind, **fields):
        with self.condition:
            events = self.events.setdefault(lease, [])
            events.append({'lease': lease, 'seq': len(events) + 1, 'kind': kind, **fields})
            self.condition.notify_all()

    def wait_for(self, predicate):
        with self.condition:
            return self.condition.wait_for(predicate, timeout=12)


class Dispatching(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.scheduler = Scheduler(Path(temp.name))
        self.scheduler.init()
        self.scheduler.queue('create', 'shared', mode='shared')
        self.scheduler.queue('create', 'timed', mode='exclusive')
        for host, slots, memory in [('large', 2, 24000), ('small', 1, 8000)]:
            self.scheduler.node('register', host, {'runtime': '/tmp/work', 'python': '/usr/bin/python3',
                                                   'runner': '/tmp/job_runner.py', 'max_runs': slots,
                                                   'vram_mib': memory})
        self.job = {'steps': [{'name': 'work', 'argv': ['true']}], 'repository': '/repo', 'commit': SHA}
        self.runner = RunnerFixture()
        for target, callback in [('controller.probe', self.probe), ('orchestrator.rpc', self.runner.rpc)]:
            mock = patch(target, side_effect=callback)
            mock.start()
            self.addCleanup(mock.stop)

    def probe(self, scheduler, candidates):
        rows = scheduler.nodes()
        return [{'node': host, 'revision': rows[host]['revision'], 'gpu_uuid': host, 'compute_pids': [],
                 'free_mib': rows[host]['config']['vram_mib'], 'total_mib': rows[host]['config']['vram_mib'],
                 'free_bytes': 10**12} for host in candidates]

    def open(self, entries, *, batch='test', allowance=None, approve=True):
        grouped = {}
        catalog = []
        for identifier, family, requires in entries:
            grouped.setdefault(family, []).append(identifier)
            catalog.append({'id': identifier, 'family': family, 'kind': 'initial', 'state': 'ready',
                            'requires': requires})
        families = [{'id': family, 'items': items, 'allowance': len(items) if allowance is None else allowance}
                    for family, items in grouped.items()]
        self.scheduler.open(batch, 'shared', {'families': families, 'entries': catalog}, ['large', 'small'])
        if approve:
            for family in grouped:
                self.command('approve', batch=batch, family=family, commit=SHA, reviewer='reviewer', evidence='review.md')

    def command(self, action, batch='test', **payload):
        return dispatch_controller(self.scheduler, batch, {'action': action, **payload})

    def item(self, identifier, **fields):
        return {'identifier': identifier, 'candidates': ['small', 'large'], 'session': 'prep-' + identifier,
                'peak_mib': 4000, 'isolation': 'shared', **fields}

    def controller(self):
        emitted = []

        def output(event):
            with self.runner.condition:
                emitted.append(event)
                self.runner.condition.notify_all()

        return Controller(self.scheduler, output=output, idle_seconds=45), emitted

    def start(self, controller):
        errors = []

        def target():
            try:
                controller.run()
            except Exception as error:
                errors.append(error)

        thread = Thread(target=target, daemon=True)
        thread.start()
        self.addCleanup(self.stop, controller, thread, errors)
        return thread, errors

    def stop(self, controller, thread, errors):
        controller.stop.set()
        controller.wake.set()
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])

    def test_ordered_first_fit_three_of_ten_and_atomic_ownership(self):
        ids = [f'job-{i}' for i in range(10)]
        self.open([(identifier, 'family', []) for identifier in ids])
        for identifier in ids:
            self.scheduler.prepare('test', identifier, self.job)
        self.scheduler.assign('test', 'execute', 'existing-executor', comparison='job-1')
        items = [self.item(identifier, peak_mib=[30000, 9000][i] if i < 2 else 4000) for i, identifier in enumerate(ids)]
        first = self.command('enqueue', items=items)
        self.assertEqual(first, self.command('enqueue', items=items))
        with self.assertRaisesRegex(ScheduleError, 'queued for the controller'):
            self.scheduler.claim('test', 'job-1', 'existing-executor', 1, 4000, self.probe(self.scheduler, ['large']))
        control, emitted = self.controller()
        control.fill(lambda *args: None)
        self.assertIn('VRAM', report(self.scheduler)['pending'][0]['blocked']['failures']['large'])
        control.fill(lambda *args: None)
        self.assertEqual([(e['comparison'], e['node']) for e in emitted],
                         [('job-1', 'large'), ('job-2', 'small'), ('job-3', 'large')])
        status = report(self.scheduler)
        self.assertEqual(len(status['active']), 3)
        self.assertEqual(len(status['pending']), 7)
        attempt = self.scheduler.attempt('test', emitted[0]['lease'])
        self.assertEqual(set(attempt['request']['executors']),
                         {status['active'][0]['executor'], 'existing-executor', 'prep-job-1'})
        self.assertFalse(self.command('drop', identifier='job-1')['dropped'])
        self.assertTrue(self.command('drop', identifier='job-0')['dropped'])
        with workspace_lock(self.scheduler.root), self.assertRaisesRegex(ScheduleError, 'already owns'):
            control.run(seconds=1)

    def test_independent_child_waits_for_published_evidence_and_timing_node(self):
        self.open([('A', 'first', []), ('B', 'second', []), ('C', 'second', ['model'])], approve=False)
        self.scheduler.prepare('test', 'A', self.job)
        with self.assertRaisesRegex(ScheduleError, 'approval'):
            self.command('enqueue', items=[self.item('A')])
        self.command('approve', family='first', commit='b'*40, reviewer='reviewer', evidence='other.md')
        with self.assertRaisesRegex(ScheduleError, 'approval'):
            self.command('enqueue', items=[self.item('A')])
        for family in ('first', 'second'):
            self.command('approve', family=family, commit=SHA, reviewer='reviewer', evidence='review.md')
        with self.assertRaisesRegex(ScheduleError, 'prepared comparison'):
            self.command('enqueue', items=[self.item('C')])
        self.scheduler.prepare('test', 'B', self.job)
        self.command('enqueue', items=[self.item('A'), self.item('B', candidates=['small'])])
        control, emitted = self.controller()
        self.start(control)
        self.assertTrue(self.runner.wait_for(lambda: len(self.runner.watch) == 1))
        a = emitted[0]['lease']
        self.runner.event(a, 'finished', output='/runs/A')
        self.assertTrue(self.runner.wait_for(lambda: any(e.get('comparison') == 'B' for e in emitted)))
        self.assertEqual([row['lease'] for row in report(self.scheduler)['analysis_pending']], [a])
        duplicate = {'status': 'finished', 'events': self.runner.events[a]}
        self.scheduler.observe('test', a, duplicate)
        with self.assertRaisesRegex(ScheduleError, 'independent'):
            self.scheduler.assign('test', 'analysis', 'prep-A', lease=a)
        with self.assertRaisesRegex(ScheduleError, 'waiting_dependencies'):
            self.scheduler.prepare('test', 'C', self.job, node='small')
        analyst = self.scheduler.assign('test', 'analysis', 'analysis-first', lease=a)
        self.scheduler.settle('test', a, 'analysis-first', analyst['version'], 'valid', 'A.md')
        with self.assertRaisesRegex(ScheduleError, 'archive receipt'):
            self.scheduler.publish_input('test', 'model', '/runs/A/model', 'a'*64, a, 'small')
        self.scheduler.archive_state('test', a, package={'size': 1})
        self.scheduler.archive_state('test', a, receipt={'id': 'pkg'})
        self.scheduler.publish_input('test', 'model', '/runs/A/model', 'a'*64, a, 'small')
        self.scheduler.prepare('test', 'C', self.job, node='small')
        with self.assertRaisesRegex(ScheduleError, 'published evidence on the prepared node'):
            self.command('enqueue', items=[self.item('C', timed=True, timing_token='unrelated')])
        with self.assertRaisesRegex(ScheduleError, 'No candidate matches'):
            self.command('enqueue', items=[self.item('C', candidates=['large'], timing_token='model')])
        self.command('enqueue', items=[self.item('C', timed=True, timing_token='model')])
        control.wake.set()
        b = next(e['lease'] for e in emitted if e.get('comparison') == 'B')
        self.runner.event(b, 'finished', output='/runs/B')
        self.assertTrue(self.runner.wait_for(lambda: any(e.get('phase') == 'finished' and e['lease'] == b for e in emitted)))
        with self.assertRaisesRegex(ScheduleError, 'another family'):
            self.scheduler.assign('test', 'analysis', 'analysis-first', lease=b)
        second = self.scheduler.assign('test', 'analysis', 'analysis-second', lease=b)
        self.assertEqual(self.scheduler.context(None, second['session'])['family'], 'second')
        self.assertTrue(self.runner.wait_for(lambda: any(e.get('comparison') == 'C' for e in emitted)))
        c = next(e for e in emitted if e.get('comparison') == 'C')
        self.assertEqual((c['node'], c['mode']), ('small', 'shared'))

    def test_catalog_coverage_requires_independent_evidence_and_protects_source(self):
        self.open([('source', 'first', [])], batch='source')
        self.open([('duplicate', 'first', []), ('unsupported', 'second', [])])
        self.scheduler.prepare('source', 'source', self.job)
        self.scheduler.assign('source', 'execute', 'executor', comparison='source')
        lease = self.scheduler.claim('source', 'source', 'executor', 1, 4000,
                                     self.probe(self.scheduler, ['large']))['lease']
        self.scheduler.observe('source', lease, {'status': 'finished', 'events': [
            {'lease': lease, 'seq': 1, 'kind': 'finished'}]})
        analyst = self.scheduler.assign('source', 'analysis', 'source-analyst', lease=lease)
        self.scheduler.settle('source', lease, 'source-analyst', analyst['version'], 'valid', 'source.md')
        with self.assertRaisesRegex(ScheduleError, 'lack settlement or coverage'):
            self.scheduler.close('test')
        with self.assertRaisesRegex(ScheduleError, 'archive receipt'):
            self.scheduler.coverage('test', 'duplicate', 'analysis-first', 'baseline-covered', 'match.md', lease)
        self.scheduler.archive_state('source', lease, package={'size': 1})
        self.scheduler.archive_state('source', lease, receipt={'id': 'pkg'})
        finding = self.scheduler.coverage('test', 'duplicate', 'analysis-first', 'baseline-covered', 'match.md', lease)
        self.assertEqual(finding['source_batch'], 'source')
        entries = {entry['id']: entry for entry in self.scheduler.status('test')['catalog']['entries']}
        self.assertEqual(entries['duplicate']['state'], 'covered')
        self.assertEqual(entries['duplicate']['completion']['source_lease'], lease)
        self.assertIsNone(entries['unsupported']['completion'])
        with self.assertRaisesRegex(ScheduleError, 'covered'):
            self.scheduler.prepare('test', 'duplicate', self.job)
        with self.assertRaisesRegex(ScheduleError, 'another family'):
            self.scheduler.coverage('test', 'unsupported', 'analysis-first', 'inapplicable', 'limit.md')
        self.scheduler.coverage('test', 'unsupported', 'analysis-second', 'inapplicable', 'limit.md')
        with self.assertRaisesRegex(ScheduleError, 'active references'):
            self.scheduler.archive_state('source', lease, reclaim=True)
        self.scheduler.close('test')
        self.scheduler.archive_state('source', lease, reclaim=True)

    def test_sixteen_listeners_resume_one_lease_and_fill_after_disconnect(self):
        for host in ('small', 'large'):
            self.scheduler.node('update', host, {'max_runs': 8, 'vram_mib': 12000})
        ids = [f'job-{n:02}' for n in range(17)]
        self.open([(identifier, 'family', []) for identifier in ids])
        for identifier in ids:
            self.scheduler.prepare('test', identifier, self.job)
        self.command('enqueue', items=[self.item(identifier, peak_mib=1000) for identifier in ids])
        self.runner.lose_start_reply = True
        control, emitted = self.controller()
        thread, errors = self.start(control)
        self.assertTrue(self.runner.wait_for(lambda: len(self.runner.watch) == 16))
        self.assertEqual(len(self.runner.starts), 16)
        a, b = [e['lease'] for e in emitted if e['event'] == 'claimed'][:2]
        with self.runner.condition:
            self.runner.offline.add(a)
            self.runner.condition.notify_all()
        self.runner.event(b, 'finished')
        self.assertTrue(self.runner.wait_for(lambda: len(self.runner.watch) == 17 and any(
            e.get('lease') == a and e['event'] == 'attention' for e in emitted)))
        self.assertEqual(self.scheduler.attempt('test', a)['phase'], 'unknown')
        self.assertEqual(len(report(self.scheduler)['active']), 16)
        self.stop(control, thread, errors)
        with self.runner.condition:
            self.runner.offline.clear()
            self.runner.watch.clear()
        self.runner.event(a, 'stage', stage='evaluate')
        restarted, _ = self.controller()
        self.start(restarted)
        self.assertTrue(self.runner.wait_for(lambda: a in self.runner.watch))
        self.assertEqual(self.runner.starts, Counter({lease: 1 for lease in self.runner.starts}))
        run = next(row for row in report(self.scheduler)['active'] if row['lease'] == a)
        self.assertEqual((run['phase'], run['seq'], run['progress']['stage']), ('running', 2, 'evaluate'))

    def test_exploration_reserves_original_items_and_requires_own_family_settlement(self):
        self.open([('A', 'family', []), ('B', 'family', []), ('X', 'other', [])], allowance=3)
        self.scheduler.prepare('test', 'A', self.job)
        self.scheduler.assign('test', 'execute', 'executor', comparison='A')
        a = self.scheduler.claim('test', 'A', 'executor', 1, 4000, self.probe(self.scheduler, ['small']))['lease']
        self.scheduler.observe('test', a, {'status': 'finished', 'events': [{'lease': a, 'seq': 1, 'kind': 'finished'}]})
        params = {'family': 'family', 'prior_lease': a, 'authorization': 'go-ahead.md', 'requires': []}
        with self.assertRaisesRegex(ScheduleError, 'settled result'):
            self.command('register-derived', identifier='D', **params)
        analysis = self.scheduler.assign('test', 'analysis', 'analyst', lease=a)
        self.scheduler.settle('test', a, 'analyst', analysis['version'], 'valid', 'A.md')
        with self.assertRaisesRegex(ScheduleError, 'same family'):
            self.command('register-derived', identifier='D', **{**params, 'family': 'other'})
        for identifier in ('D', 'E'):
            self.command('register-derived', identifier=identifier, **params)
            self.scheduler.prepare('test', identifier, self.job)
        self.command('enqueue', items=[self.item('D')])
        with self.assertRaisesRegex(ScheduleError, 'allowance'):
            self.command('enqueue', items=[self.item('E')])
        self.command('drop', identifier='D')
        self.command('enqueue', items=[self.item('E')])
        self.scheduler.prepare('test', 'B', self.job)
        self.command('enqueue', items=[self.item('B')])

    def test_rejected_start_retains_original_lease_and_manual_lease_is_not_started(self):
        self.open([('A', 'family', []), ('B', 'family', [])])
        self.scheduler.prepare('test', 'A', self.job)
        self.scheduler.prepare('test', 'B', self.job)
        self.scheduler.assign('test', 'execute', 'manual', comparison='B')
        b = self.scheduler.claim('test', 'B', 'manual', 1, 4000, self.probe(self.scheduler, ['large']))['lease']
        self.command('enqueue', items=[self.item('A')])
        self.runner.reject_start = True
        control, emitted = self.controller()
        thread, errors = self.start(control)
        self.assertTrue(self.runner.wait_for(lambda: any(e.get('kind') == 'start_rejected' for e in emitted)))
        self.stop(control, thread, errors)
        a = next(e['lease'] for e in emitted if e['event'] == 'claimed')
        self.assertEqual(self.runner.starts, Counter({a: 1}))
        self.assertEqual({row['lease'] for row in report(self.scheduler)['active']}, {a, b})
        self.assertEqual(self.controller()[0].launch_policy('test', a), ('blocked', None))

    def test_cross_batch_claim_and_native_snapshot_keep_dispatch_identity(self):
        self.scheduler.node('update', 'small', {'max_runs': 1})
        for batch in ('one', 'two'):
            self.open([('A', 'family', [])], batch=batch)
            self.scheduler.prepare(batch, 'A', self.job)
            self.command('enqueue', batch=batch, items=[self.item('A', candidates=['small'])])
        control, emitted = self.controller()
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda _: control.fill(lambda *args: None), range(2)))
        self.assertEqual([(e['batch'], e['comparison']) for e in emitted], [('one', 'A')])
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'backup.zip'
            export(self.scheduler, path)
            restored = Scheduler(Path(directory) / 'rehydrated')
            restore(restored, path)
            self.assertEqual(report(restored), report(self.scheduler))
            self.assertEqual(Controller(restored).launch_policy('one', emitted[0]['lease'])[0], 'launch')

    def test_resume_unstarted_lease_but_do_not_relaunch_if_its_started_record_disappears(self):
        self.open([('A', 'family', [])])
        self.scheduler.prepare('test', 'A', self.job)
        self.command('enqueue', items=[self.item('A')])
        control, emitted = self.controller()
        control.fill(lambda *args: None)
        lease = emitted[0]['lease']
        self.assertEqual(self.scheduler.attempt('test', lease)['phase'], 'leased')
        self.runner.lose_start_request = True
        restarted, events = self.controller()
        self.start(restarted)
        self.assertTrue(self.runner.wait_for(lambda: lease in self.runner.watch))
        self.assertEqual(self.runner.starts, Counter({lease: 2}))
        with self.runner.condition:
            self.runner.events.pop(lease)
            self.runner.condition.notify_all()
        self.assertTrue(self.runner.wait_for(lambda: any(e.get('kind') == 'missing_run' for e in events)))
        self.assertEqual(self.runner.starts, Counter({lease: 2}))
        self.assertEqual(self.scheduler.attempt('test', lease)['phase'], 'unknown')


if __name__ == '__main__':
    unittest.main()
