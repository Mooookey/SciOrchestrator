"""Extract completed assistant text from the activity of one local Codex chat."""

import json
import os
from uuid import UUID


VISIBLE_PHASES = {'commentary', 'partial_answer', 'final_answer'}


def locate(sessions, thread_id):
    try:
        canonical = str(UUID(thread_id))
    except ValueError:
        raise ValueError('Expected the UUID of a local Codex conversation.') from None
    matches = list(sessions.rglob(f'rollout-*-{canonical}.jsonl'))
    if len(matches) != 1:
        raise ValueError('Expected exactly one local journal for the selected Codex conversation.')
    return matches[0]


def assistant_text(line):
    try:
        record = json.loads(line)
    except ValueError:
        return None
    if not isinstance(record, dict) or record.get('type') != 'response_item':
        return None
    payload = record.get('payload')
    if not isinstance(payload, dict) or (payload.get('type'), payload.get('role')) != ('message', 'assistant'):
        return None
    phase = payload.get('phase')
    content = payload.get('content')
    if not isinstance(phase, str) or phase not in VISIBLE_PHASES or not isinstance(content, list):
        return None
    text = '\n'.join(part['text'] for part in content if isinstance(part, dict)
                     and part.get('type') == 'output_text' and isinstance(part.get('text'), str)).strip()
    return (phase, text) if text else None


def identity(stat):
    return stat.st_dev, stat.st_ino


class JournalTail:
    def __init__(self, path, source):
        self.path = path
        self.source = source
        self.identity = identity(os.fstat(source.fileno()))
        self.offset = source.seek(0, os.SEEK_END)
        self.pending = b''

    def messages(self):
        try:
            current = self.path.stat()
        except FileNotFoundError:
            raise ValueError('The Codex journal was moved. Reopen the notifier for this chat.') from None
        if identity(current) != self.identity or current.st_size < self.offset:
            raise ValueError('The Codex journal was replaced. Reopen the notifier for this chat.')
        while chunk := self.source.read(65536):
            self.offset += len(chunk)
            lines = (self.pending + chunk).split(b'\n')
            self.pending = lines.pop()
            for line in lines:
                message = assistant_text(line)
                if message is not None:
                    yield message
