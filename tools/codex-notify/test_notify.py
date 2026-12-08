import http.client
import io
import json
import os
from pathlib import Path
import queue
import tempfile
import threading
import unittest
import urllib.error
from unittest.mock import Mock
from uuid import uuid4

from feishu import Feishu, MAX_BODY, TRUNCATED, request_body
from journal import JournalTail, assistant_text, locate
from notify import send_messages


def message(phase, text, role='assistant'):
    return json.dumps({
        'type': 'response_item',
        'payload': {'type': 'message', 'role': role, 'phase': phase,
                    'content': [{'type': 'output_text', 'text': text}]},
    }, ensure_ascii=False).encode('utf-8') + b'\n'


def response(code):
    result = io.BytesIO(json.dumps({'code': code}).encode('utf-8'))
    result.status = 200
    return result


class JournalTests(unittest.TestCase):
    def test_only_complete_visible_assistant_text(self):
        for phase in ('commentary', 'partial_answer', 'final_answer'):
            self.assertEqual(assistant_text(message(phase, '简报')), (phase, '简报'))
        self.assertIsNone(assistant_text(message('commentary', '用户', role='user')))
        self.assertIsNone(assistant_text(message('commentary', '   ')))
        self.assertIsNone(assistant_text(b'{"type":"event_msg","payload":{"type":"agent_message"}}'))
        self.assertIsNone(assistant_text(b'{"type":"response_item","payload":{"type":"reasoning"}}'))
        self.assertIsNone(assistant_text(b'{"type":"response_item","payload":{"type":"mcp_tool_call"}}'))
        self.assertIsNone(assistant_text(b'{"type":"response_item","payload":{"type":"message"'))

    def test_split_write_and_duplicate_wake(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, 'rollout.jsonl')
            path.write_bytes(message('commentary', '历史'))
            with path.open('rb') as source, path.open('ab', buffering=0) as writer:
                tail = JournalTail(path, source)
                first = message('commentary', '先发送的简报')
                writer.write(first[:-2])
                self.assertEqual(list(tail.messages()), [])
                writer.write(first[-2:])
                self.assertEqual(list(tail.messages()), [('commentary', '先发送的简报')])
                self.assertEqual(list(tail.messages()), [])
                writer.write(message('commentary', '第二条简报') + message('final_answer', '最终回复'))
                self.assertEqual(list(tail.messages()), [('commentary', '第二条简报'), ('final_answer', '最终回复')])

    def test_locates_only_selected_chat(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target, other = str(uuid4()), str(uuid4())
            (root / f'rollout-x-{other}.jsonl').touch()
            selected = root / f'rollout-y-{target}.jsonl'
            with self.assertRaises(ValueError):
                locate(root, target)
            selected.touch()
            self.assertEqual(locate(root, target), selected)
            (root / f'rollout-z-{target}.jsonl').touch()
            with self.assertRaises(ValueError):
                locate(root, target)

    @unittest.skipUnless(os.name == 'nt', 'Windows directory API')
    def test_actual_windows_file_change_callback(self):
        from windows import DirectoryChanges, open_journal, wait

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, 'rollout.jsonl')
            path.touch()
            with open_journal(path) as source, DirectoryChanges(path.parent) as changes:
                changes.arm()
                tail = JournalTail(path, source)
                with path.open('ab', buffering=0) as writer:
                    writer.write(message('commentary', '立即'))
                self.assertEqual(wait(changes.event.value, timeout=3), 0)
                changes.complete()
                changes.arm()
                self.assertEqual(list(tail.messages()), [('commentary', '立即')])


class FeishuTests(unittest.TestCase):
    def bot(self, opener, clock=lambda: 1599360473):
        return Feishu('https://open.feishu.cn/open-apis/bot/v2/hook/demo', 'demo-secret',
                      opener=opener, clock=clock)

    def test_signature_and_utf8_cap(self):
        signed = json.loads(request_body('短消息', 'demo-secret', 1599360473))
        self.assertEqual(signed['timestamp'], '1599360473')
        self.assertEqual(signed['sign'], '3/MaVZ8JLIy4TUG+7KSFJqvUkTKd+HWY8g+56DZWq8s=')
        text = ('测🙂"\n' * 20000)
        body = request_body(text, 'demo-secret', 1599360473)
        truncated = json.loads(body)['content']['text']
        self.assertLessEqual(len(body), MAX_BODY)
        self.assertTrue(truncated.endswith(TRUNCATED))
        self.assertTrue(text.startswith(truncated.removesuffix(TRUNCATED)))

    def test_retry_and_resign(self):
        rate_limit = urllib.error.HTTPError('unused', 429, '', None, None)
        opener = Mock(side_effect=(rate_limit, response(11232), response(0)))
        timestamps = iter((1599360473, 1599360474, 1599360477))
        stop = Mock()
        stop.wait.return_value = False
        self.assertEqual(self.bot(opener, lambda: next(timestamps)).send('简报', stop), 'sent')
        self.assertEqual([call.args[0] for call in stop.wait.call_args_list], [0, 1, 3])
        requests = [json.loads(call.args[0].data) for call in opener.call_args_list]
        self.assertEqual(len({request['sign'] for request in requests}), 3)
        self.assertTrue(all(call.kwargs['timeout'] == 5 for call in opener.call_args_list))

    def test_permanent_error_and_retry_limit(self):
        opener = Mock(return_value=response(19021))
        stop = Mock()
        stop.wait.return_value = False
        self.assertEqual(self.bot(opener).send('简报', stop), 'FEISHU_19021')
        opener.assert_called_once()
        opener = Mock(side_effect=(http.client.IncompleteRead(b''), TimeoutError(), TimeoutError()))
        self.assertEqual(self.bot(opener).send('简报', stop), 'NETWORK')
        self.assertEqual(opener.call_count, 3)

    def test_stopping_discards_unsent_messages(self):
        stop = threading.Event()
        messages = queue.Queue()
        messages.put(('commentary', '在途'))
        messages.put(('final_answer', '仍在排队'))
        bot = Mock()

        def finish_request(*_):
            stop.set()
            return 'sent'

        bot.send.side_effect = finish_request
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory, 'latest.json')
            send_messages(bot, messages, stop, {'sent': 0, 'failed': 0}, state)
            self.assertEqual(json.loads(state.read_text())['sent'], 1)
        bot.send.assert_called_once()


if __name__ == '__main__':
    unittest.main()
