"""Run the Windows Codex-to-Feishu notifier independently of the harness."""

import argparse
from contextlib import contextmanager
import getpass
import hashlib
import json
import os
from pathlib import Path
import queue
import subprocess
import sys
from tempfile import NamedTemporaryFile
import threading
import time
from uuid import UUID, uuid4

from feishu import Feishu
from journal import JournalTail, locate


CONFIG = Path(__file__).with_name('feishu.local.json')
DELIVERY_GAP = 0.65  # Keep even bursts below the bot's published per-minute limit.


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    file = NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                              prefix=path.name + '.', delete=False)
    temporary = Path(file.name)
    try:
        with file:
            json.dump(value, file, ensure_ascii=False)
            file.write('\n')
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def configure():
    # getpass falls back to echoed input on some noninteractive hosts. Require a terminal.
    if not sys.stdin.isatty():
        raise ValueError('Open a local PowerShell terminal to configure Feishu credentials.')
    webhook = getpass.getpass('Feishu Webhook URL: ')
    secret = getpass.getpass('Feishu signing secret: ')
    Feishu(webhook, secret)
    write_json(CONFIG, {'webhook': webhook, 'secret': secret})
    print('Feishu credentials saved. Run start.ps1 again to enable forwarding.')


def credentials():
    try:
        data = json.loads(CONFIG.read_text(encoding='utf-8-sig'))
    except FileNotFoundError:
        raise ValueError('Configure Feishu first with start.ps1 -Configure.') from None
    except (UnicodeError, ValueError):
        raise ValueError('Invalid local Feishu configuration. Run start.ps1 -Configure.') from None
    if not isinstance(data, dict):
        raise ValueError('Invalid local Feishu configuration. Run start.ps1 -Configure.')
    return Feishu(data.get('webhook'), data.get('secret'))


class Control:
    def __init__(self):
        from windows import Event, Mutex, open_journal

        self.Event = Event
        self.Mutex = Mutex
        self.open_shared = open_journal
        user = hashlib.sha256(str(Path.home()).casefold().encode()).hexdigest()[:20]
        self.name = f'Local\\SciOrchestrator.CodexNotify.{user}'
        self.state = Path(os.environ['LOCALAPPDATA']) / 'SciOrchestrator' / 'codex-notify' / 'latest.json'
        home = Path(os.environ.get('CODEX_HOME') or Path.home() / '.codex')
        self.sessions = home / 'sessions'

    @contextmanager
    def locked(self):
        with self.Mutex(self.name + '.control') as mutex:
            if not mutex.wait(15):
                raise ValueError('Another start or stop operation is in progress.')
            try:
                yield
            finally:
                mutex.release()

    def status(self):
        try:
            with self.open_shared(self.state) as source:
                return json.load(source)
        except (FileNotFoundError, ValueError):
            return {}

    def start(self, thread):
        try:
            thread = str(UUID(thread))
        except ValueError:
            raise ValueError('Expected the UUID of a local Codex conversation.') from None
        with self.locked(), self.Mutex(self.name + '.running') as running:
            if not running.wait(0):
                if self.status().get('thread') == thread:
                    print(f'Already forwarding Codex conversation {thread}.')
                    return
                raise ValueError('Another conversation is being forwarded. Run stop.ps1 first.')
            running.release()
            locate(self.sessions, thread)
            credentials()
            ticket = uuid4().hex
            with self.Event(self.name + '.ready.' + ticket) as ready, self.Event(self.name + '.stop') as stop:
                stop.reset()
                child = subprocess.Popen(
                    [sys.executable, '-B', str(Path(__file__).resolve()), 'worker', '--thread', thread,
                     '--ticket', ticket],
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP,
                )
                if not ready.wait(10):
                    stop.set()
                    raise ValueError('The notifier did not acknowledge startup.')
                status = self.status()
                if status.get('ticket') != ticket or status.get('state') != 'running' or child.poll() is not None:
                    raise ValueError(f'The notifier could not start ({status.get("error", "START_FAILED")}).')
                print(f'Forwarding new messages from Codex conversation {thread}.')

    def stop(self):
        with self.locked(), self.Mutex(self.name + '.running') as running, self.Event(self.name + '.stop') as stop:
            if running.wait(0):
                running.release()
                print('Codex notifications are already off.')
                return
            stop.set()
            if not running.wait(15):
                raise ValueError('Stop requested. The notifier is still finishing an in-flight request.')
            running.release()
            print('Codex notifications are off.')

    def worker(self, thread, ticket):
        from windows import DirectoryChanges, open_journal, wait

        with self.Event(self.name + '.ready.' + ticket) as ready, self.Event(self.name + '.stop') as stop, \
                self.Mutex(self.name + '.running') as running:
            if not running.wait(0):
                ready.set()
                return
            status = {'thread': thread, 'ticket': ticket, 'state': 'starting', 'sent': 0, 'failed': 0}
            try:
                path = locate(self.sessions, thread)
                bot = credentials()
                with open_journal(path) as source, DirectoryChanges(path.parent) as changes:
                    changes.arm()
                    tail = JournalTail(path, source)
                    messages = queue.Queue()
                    sender = threading.Thread(target=send_messages,
                                              args=(bot, messages, stop, status, self.state))
                    status['state'] = 'running'
                    write_json(self.state, status)
                    sender.start()
                    try:
                        ready.set()
                        while wait(stop.value, changes.event.value) == 1:
                            changes.complete()
                            changes.arm()
                            for message in tail.messages():
                                if stop.wait(0):
                                    break
                                messages.put(message)
                    finally:
                        stop.set()
                        messages.put(None)
                        sender.join()
                status['state'] = 'stopped'
            except (OSError, ValueError) as error:
                status['state'] = 'error'
                status['error'] = (f'WINDOWS_{error.winerror}' if getattr(error, 'winerror', None)
                                   else 'JOURNAL_OR_CONFIGURATION_UNAVAILABLE')
            finally:
                try:
                    write_json(self.state, status)
                finally:
                    ready.set()
                    running.release()


def send_messages(bot, messages, stop, status, state_file):
    next_send = 0

    def rate_limit():
        nonlocal next_send
        if stop.wait(max(0, next_send - time.monotonic())):
            return False
        next_send = time.monotonic() + DELIVERY_GAP
        return True

    while (message := messages.get()) is not None and not stop.wait(0):
        phase, text = message
        result = bot.send(text, stop, rate_limit)
        if result is None:
            return
        status['last_phase'] = phase
        status['last_result'] = result
        status['sent' if result == 'sent' else 'failed'] += 1
        write_json(state_file, status)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('configure', 'start', 'stop', 'status', 'worker'))
    parser.add_argument('--thread', default=os.environ.get('CODEX_THREAD_ID'))
    parser.add_argument('--ticket')
    args = parser.parse_args()
    if os.name != 'nt':
        parser.error('The notifier requires Windows.')
    if args.command in ('start', 'worker') and not args.thread:
        parser.error('Specify the Codex conversation with --thread.')
    if args.command == 'worker' and not args.ticket:
        parser.error('Use start.ps1 to start the background worker.')
    try:
        if args.command == 'configure':
            configure()
            return 0
        control = Control()
        if args.command == 'start':
            control.start(args.thread)
        elif args.command == 'stop':
            control.stop()
        elif args.command == 'status':
            print(json.dumps(control.status()))
        else:
            control.worker(args.thread, args.ticket)
        return 0
    except ValueError as error:
        print(str(error), file=sys.stderr)
    except OSError as error:
        print(f'Notifier system error ({getattr(error, "winerror", None) or error.errno}).', file=sys.stderr)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
