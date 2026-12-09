"""Invoke the existing named SSH MCP launcher without exposing its arguments."""

import json
from contextlib import closing
import os
from pathlib import Path
from queue import Empty, Queue
import shlex
import sqlite3
import subprocess
from threading import Thread


class RemoteError(RuntimeError):
    pass


def launcher_for(database, name):
    try:
        with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True)) as db:
            return db.execute('SELECT command, args FROM servers WHERE name=?', (name,)).fetchone()
    except sqlite3.Error as error:
        raise RemoteError(f'Cannot read live MCP Router configuration for {name}: {error}') from None


class Route:
    def __init__(self, name):
        self.name = name
        self.process = None

    def __enter__(self):
        database = Path(os.environ['APPDATA']) / 'MCP Router' / 'mcprouter.db'
        launcher = launcher_for(database, self.name)
        if launcher is None:
            raise RemoteError(f'Configured MCP route missing: {self.name}')
        try:
            self.process = subprocess.Popen([launcher[0], *json.loads(launcher[1])],
                                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                            stderr=subprocess.DEVNULL, encoding='utf-8',
                                            cwd=database.parent,
                                            creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
        except OSError:
            raise RemoteError(f'Cannot start configured MCP launcher for {self.name}') from None
        self.inbox = Queue()
        self.sequence = 0
        Thread(target=self.read, daemon=True).start()
        try:
            self.rpc('initialize', {'protocolVersion': '2024-11-05', 'capabilities': {},
                                    'clientInfo': {'name': 'hergf-harness', 'version': '1'}}, 25)
            self.send({'method': 'notifications/initialized'})
            self.tool = self.name + '__execute-command'
            listed = self.rpc('tools/list', {}, 20)
            if self.tool not in {tool['name'] for tool in listed.get('tools', [])}:
                raise RemoteError(f'Configured launcher does not expose {self.tool}')
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def read(self):
        try:
            for line in self.process.stdout:
                try:
                    self.inbox.put(json.loads(line))
                except ValueError:
                    continue
        finally:
            self.inbox.put(None)

    def send(self, message):
        try:
            self.process.stdin.write(json.dumps({'jsonrpc': '2.0', **message}) + '\n')
            self.process.stdin.flush()
        except OSError:
            raise RemoteError('MCP connection closed') from None

    def rpc(self, method, params, timeout):
        self.sequence += 1
        self.send({'id': self.sequence, 'method': method, 'params': params})
        while True:
            try:
                reply = self.inbox.get(timeout=timeout)
            except Empty:
                raise RemoteError(f'MCP response deadline for {method}') from None
            if reply is None:
                raise RemoteError(f'MCP launcher disconnected: {self.name}')
            if reply.get('id') != self.sequence:
                continue
            if 'error' in reply:
                raise RemoteError(f'MCP rejected {method} ({reply["error"].get("code")})')
            return reply['result']

    def call(self, node, operation, payload, timeout=24):
        arguments = [node['python'], '-B', node['runner'], '--root', node['root'],
                     '--node', node['id'], '--repository', node['repository'],
                     '--python', node['python'], '--outbox', node['outbox']]
        if 'runner_sha256' not in node:
            arguments.extend(['--gpu', str(node['gpu'])])
        if node.get('shared_gpu_lock'):
            arguments.append('--shared-gpu-lock')
        command = shlex.join([*arguments, operation, json.dumps(payload, ensure_ascii=True)])
        reply = self.execute(command, timeout)
        for block in reply.get('content', []):
            if block.get('type') != 'text':
                continue
            for line in block['text'].splitlines():
                if not line.startswith('HERGF_RUNNER '):
                    continue
                result = json.loads(line.partition(' ')[2])
                if 'error' in result:
                    raise RemoteError(f"Runner: {result['error']}")
                return result
        raise RemoteError('No runner response received over the configured MCP route')

    def execute(self, command, timeout):
        return self.rpc('tools/call', {'name': self.tool, 'arguments': {
            'cmdString': command, 'timeout': timeout * 1000}}, timeout + 12)

    def __exit__(self, *_):
        if self.process is None:
            return
        self.process.stdin.close()
        try:
            self.process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            self.process.terminate()
            self.process.wait(timeout=5)
        self.process.stdout.close()
