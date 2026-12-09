"""Exercise source sealing, readback and release on Linux."""

import os
from pathlib import Path
import json
from tempfile import TemporaryDirectory
import tarfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

if os.name != 'nt':
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'research-transfer'))
    from runner import Runner, atomic, digest
    from cloud import acknowledge, readback, submit
    from transfer_core import Queue, TransferError


@unittest.skipIf(os.name == 'nt', 'Source queue and archive runner run on Linux')
class RunnerArchive(unittest.TestCase):
    def test_reserve_modern_single_gpu_lease(self):
        with TemporaryDirectory(prefix='hergf-manifest-test-') as tmp:
            root = Path(tmp)
            runner = Runner(SimpleNamespace(root=root, repository=root, outbox=root))
            spec = {'config': {}, 'batch': '20261209-145344', 'exp': 'E17', 'node': 'test',
                    'lease': 'a' * 32, 'comparison': 'B0', 'commit': 'b' * 40, 'attempt': 1,
                    'input': {}, 'relative': 'test-output', 'source_remote': 'test-repository'}
            with patch.object(runner, 'validate_job', return_value={}):
                output = root / 'run'
                runner.reserve_output(root, spec, output)
            manifest = json.loads((output / 'run_manifest.json').read_text(encoding='utf-8'))
            self.assertEqual(manifest['gpu'], 0)
            self.assertNotIn('gpu', spec)

    def test_recovered_reference_keeps_committed_prefix_and_replay(self):
        with TemporaryDirectory(prefix='hergf-reference-test-') as tmp:
            root = Path(tmp)
            runner = Runner(SimpleNamespace(root=root, repository=root, outbox=root))
            relative = '20261209-145344/family/scenes/synthetic/b0-a01'
            lease = 'a' * 32
            parent_spec = {'lease': lease, 'batch': '20261209-145344', 'exp': 'E17', 'folder': 'family',
                           'scene': 'synthetic', 'variant': 'b0', 'attempt': 1, 'relative': relative,
                           'comparison': 'B0', 'commit': 'b' * 40, 'config': {},
                           'input': {'observation_digest': 'c' * 64}}
            spec = {**parent_spec, 'lease': 'd' * 32, 'attempt': 2, 'relative': relative[:-1] + '2',
                    'resume_relative': relative, 'resume_lease': lease}
            parent, output = runner.output(parent_spec), runner.output(spec)
            (parent / 'replay').mkdir(parents=True)
            output.mkdir(parents=True)
            task = runner.task(lease)
            task.mkdir(parents=True)
            atomic(task / 'spec.json', parent_spec)
            atomic(task / 'event-000001.json', {'lease': lease, 'kind': 'failed', 'stage': 'train', 'seq': 1})
            atomic(parent / 'run_manifest.json', {'lease': lease})
            for name in ('latest.pt', 'best-015000.pt', 'replay/resume-003500.pt', 'replay/best-003500.pt'):
                (parent / name).write_text(name, encoding='utf-8')
            events = [{'event': 'control_end', 'q': q, 'step': 3000 + q * 750, 'render_counts': {'observe': 1}}
                      for q in range(1, 23)]
            prior_events = '\n'.join(map(json.dumps, events[:20])) + '\n'
            current_events = '\n'.join(map(json.dumps, events[20:])) + '\n'
            (parent / 'events.jsonl').write_text(prior_events, encoding='utf-8')
            (output / 'events.jsonl').write_text(current_events, encoding='utf-8')

            def facts(step, rounds, file):
                return {'kind': 'resume', 'config': {}, 'manifest_hash': 'c' * 64,
                        'model': {'clock': {'step': step}}, 'control': {'q': rounds},
                        'best_ref': {'file': file.name, 'sha256': digest(file)}}

            with patch('torch.load', side_effect=[facts(18500, 20, parent / 'best-015000.pt'),
                                                  facts(3500, 0, parent / 'replay/best-003500.pt')]):
                runner.preserve_reference_recovery(output, spec)
            self.assertEqual(runner.control_events(output / 'recovery/control-events.jsonl'), events)
            self.assertEqual((output / 'events.jsonl').read_text(encoding='utf-8'), current_events)
            self.assertEqual((output / 'recovery/source-events.jsonl').read_text(encoding='utf-8'), prior_events)
            self.assertEqual(digest(output / 'replay/resume-003500.pt'), digest(parent / 'replay/resume-003500.pt'))
            self.assertEqual(digest(output / 'recovery/latest.pt'), digest(parent / 'latest.pt'))

    def test_seal_and_release_after_verified_readback(self):
        with TemporaryDirectory(prefix='hergf-archive-test-') as tmp:
            root = Path(tmp)
            outbox = root / 'outbox'
            outbox.mkdir()
            runner = Runner(SimpleNamespace(root=root, repository=root, outbox=outbox))
            lease = 'a' * 32
            spec = {'lease': lease, 'batch': '20261205-180000', 'exp': 'DEMO', 'variant': 'v',
                    'archive_mode': 'drive', 'folder': 'family', 'scene': 'synthetic', 'attempt': 1,
                    'relative': '20261205-180000/family/scenes/synthetic/v-a01', 'package_bytes': 1024}
            output = runner.output(spec)
            for name in ('checkpoints', 'models', 'replay'):
                (output / name).mkdir(parents=True)
            for name in ('checkpoints/latest.pt', 'checkpoints/best-000200.pt', 'checkpoints/best-000100.pt',
                         'checkpoints/resume-000100.pt', 'models/selected.pt', 'replay/resume-000150.pt'):
                (output / name).write_bytes(name.encode())
            atomic(output / 'summary.json',
                   {'best_ref': {'file': 'best-000200.pt', 'sha256': digest(output / 'checkpoints/best-000200.pt')},
                    'replay': [{'file': 'resume-000150.pt'}]})
            task = runner.task(lease)
            task.mkdir(parents=True)
            atomic(task / 'spec.json', spec)
            atomic(output / 'run_manifest.json', {'lease': lease})
            with patch.object(runner, 'lookup', return_value={'status': 'finished'}), patch.object(
                    runner, 'write_provenance'):
                package = runner.seal({'lease': lease})
            with tarfile.open(package['source']) as tar:
                self.assertIn('models/selected.pt', tar.getnames())
                self.assertIn('replay/resume-000150.pt', tar.getnames())
                self.assertIn('checkpoints/best-000200.pt', tar.getnames())
                self.assertNotIn('checkpoints/best-000100.pt', tar.getnames())
                self.assertNotIn('checkpoints/resume-000100.pt', tar.getnames())
            state = root / '.local' / 'state' / 'research-transfer'
            queue = Queue(state / 'queue.sqlite3')
            job, = submit(queue, 'node2', [{'source': package['source'], 'relative': package['drive_relative'],
                                           'disposable': True, 'mode': 'drive'}], outbox)
            receipt = {**package, 'id': job, 'instance': 'node2', 'drive_folder': 'batch-dir', 'stage': 'done'}
            with self.assertRaisesRegex(TransferError, 'not verified'):
                acknowledge(queue, outbox, receipt)
            staging = Path(readback(queue, outbox, job, False)['directory']) / package['name']
            staging.write_bytes(b'x' * package['size'])
            with self.assertRaisesRegex(TransferError, 'differs'):
                readback(queue, outbox, job, True)
            self.assertTrue(Path(package['source']).exists())
            self.assertTrue((output / 'checkpoints/resume-000100.pt').exists())
            staging.write_bytes(Path(package['source']).read_bytes())
            self.assertEqual(readback(queue, outbox, job, True)['sha256'], package['sha256'])
            self.assertFalse(staging.exists())
            for _ in range(2):
                self.assertEqual(acknowledge(queue, outbox, receipt)['cleanup'], 'retained_for_release')
            with patch.object(Path, 'home', return_value=root):
                for _ in range(2):
                    self.assertTrue(runner.release({'lease': lease, 'receipt': receipt})['released'])
            self.assertFalse(Path(package['source']).exists())
            self.assertFalse((output / 'checkpoints/resume-000100.pt').exists())
