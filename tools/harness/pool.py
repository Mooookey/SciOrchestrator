"""Shared controller-side node membership and power state for modern batches."""

from contextlib import closing, contextmanager
import json
from pathlib import PurePosixPath
import re
import sqlite3

from batch_inputs import MAX_NODES, node_inputs
from state import ACTIVE, Batch, StateError, encode


SCHEMA = """
CREATE TABLE IF NOT EXISTS pool_node (
    id TEXT PRIMARY KEY, config TEXT NOT NULL, state TEXT NOT NULL, host TEXT);
CREATE TABLE IF NOT EXISTS pool_batch (batch TEXT PRIMARY KEY, quark_root TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pool_binding (
    batch TEXT NOT NULL REFERENCES pool_batch, node TEXT NOT NULL REFERENCES pool_node,
    config TEXT NOT NULL, error TEXT, PRIMARY KEY(batch,node));
CREATE TABLE IF NOT EXISTS pool_state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""
IDENTITY = ('route', 'console_instance', 'transfer_instance')
EMPTY_POWER = {'target': None, 'participants': [], 'batches': [], 'nodes': {}}


def physical(node):
    return {**{key: value for key, value in node.items() if key not in ('root', 'enabled', 'pool_state')},
            'shared_gpu_lock': True}


class Pool:
    def __init__(self, root):
        self.root = root
        self.path = root / 'gpu-pool.sqlite3'

    def connect(self, read=False):
        if read:
            db = sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True, timeout=30)
        else:
            db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys=ON')
        return closing(db)

    @contextmanager
    def locked(self, initialize=False):
        with self.connect() as db, db:
            if initialize:
                db.executescript(SCHEMA)
            db.execute('BEGIN IMMEDIATE')
            yield db

    @staticmethod
    def power(db):
        row = db.execute("SELECT value FROM pool_state WHERE key='power'").fetchone()
        return json.loads(row[0]) if row else dict(EMPTY_POWER)

    @staticmethod
    def save_power(db, power):
        db.execute("INSERT OR REPLACE INTO pool_state VALUES ('power',?)", (encode(power),))

    @staticmethod
    def paused(db):
        row = db.execute("SELECT value FROM pool_state WHERE key='paused'").fetchone()
        return row is not None and row[0] == 'true'

    @staticmethod
    def pause(db, pause):
        db.execute("INSERT OR REPLACE INTO pool_state VALUES ('paused',?)", (encode(pause),))

    def open_batches(self, db):
        for row in db.execute('SELECT batch FROM pool_batch ORDER BY batch'):
            batch = Batch(self.root / row['batch'])
            if not batch.is_closed():
                yield batch

    def enroll_existing(self, db):
        existing = db.execute('SELECT count(*) FROM pool_batch').fetchone()[0]
        for path in sorted(self.root.iterdir()):
            if not re.fullmatch(r'\d{8}-\d{6}', path.name) or not (path / 'state.sqlite3').is_file():
                continue
            batch = Batch(path)
            binding = batch.frozen_binding()
            if 'plan_ref' in binding and not batch.is_closed() and not self.member(db, path.name):
                if not existing and batch.status_power()['target']:
                    raise StateError('Complete the existing batch power transition before migrating: ' + path.name)
                self.register(db, binding, batch.directory.name)
        return self.summary(db)

    @staticmethod
    def member(db, batch):
        return db.execute('SELECT 1 FROM pool_batch WHERE batch=?', (batch,)).fetchone() is not None

    @staticmethod
    def validate_host(db, node, host=None):
        for row in db.execute('SELECT * FROM pool_node WHERE id<>?', (node['id'],)):
            other = json.loads(row['config'])
            if ((host and row['host'] == host) or any(other[k] == node[k] for k in IDENTITY)):
                raise StateError(f"{node['id']}: host, route, console and transfer source must be unique")

    def seed(self, db, node):
        row = db.execute('SELECT config,state FROM pool_node WHERE id=?', (node['id'],)).fetchone()
        if row:
            if json.loads(row['config']) != physical(node) or row['state'] != 'active':
                raise StateError(f"{node['id']}: binding conflicts with the shared node; use the pool profile")
            return
        self.validate_host(db, node)
        self.check_limit(db)
        db.execute("INSERT INTO pool_node VALUES (?,?,'active',NULL)", (node['id'], encode(physical(node))))

    @staticmethod
    def check_limit(db):
        if db.execute("SELECT count(*) FROM pool_node WHERE state<>'retired'").fetchone()[0] >= MAX_NODES:
            raise StateError(f'The resource pool supports at most {MAX_NODES} registered hosts')

    def register(self, db, binding, name, validated=None):
        if self.member(db, name):
            return
        current = self.power(db)
        if current['target'] and any(self.open_batches(db)):
            raise StateError('Finish and close the current pool power cycle before opening another batch')
        if current['target']:
            self.save_power(db, EMPTY_POWER)
        root = binding['quark_root']
        if db.execute('SELECT 1 FROM pool_batch WHERE quark_root<>? LIMIT 1', (root,)).fetchone():
            raise StateError('Use the same Quark archive root as the shared resource pool')
        db.execute('INSERT INTO pool_batch VALUES (?,?)', (name, root))
        for node in binding['nodes']:
            self.seed(db, node)
        for node, error in (validated if validated is not None else [(n, None) for n in binding['nodes']]):
            self.save_binding(db, name, node, error)

    @staticmethod
    def save_binding(db, batch, node, error):
        if not error:
            for row in db.execute("SELECT batch,config FROM pool_binding WHERE node=? AND batch<>? AND error IS NULL",
                                  (node['id'], batch)):
                if json.loads(row['config'])['root'] == node['root']:
                    raise StateError(f"{node['id']}: batch {row['batch']} already owns this runner root")
        db.execute('INSERT OR REPLACE INTO pool_binding VALUES (?,?,?,?)',
                   (batch, node['id'], encode(node), error))

    def rows(self, db, name):
        return list(db.execute('''SELECT b.config,b.error,n.state,n.host FROM pool_binding b
            JOIN pool_node n ON n.id=b.node WHERE b.batch=? ORDER BY b.rowid''', (name,)))

    def nodes(self, db, name, *, eligible=False):
        return [{**json.loads(row['config']), 'pool_state': row['state'], 'shared_gpu_lock': True}
                for row in self.rows(db, name) if not row['error'] and (not eligible or row['state'] == 'active')]

    def binding_nodes(self, name):
        if self.path.is_file():
            with self.connect(read=True) as db:
                if self.member(db, name):
                    return self.nodes(db, name)
        return None

    def from_any_batch(self, db, identifier):
        row = db.execute('''SELECT config FROM pool_binding WHERE node=? AND error IS NULL
            ORDER BY batch LIMIT 1''', (identifier,)).fetchone()
        if not row:
            raise StateError('Node has no verified source binding')
        return json.loads(row['config'])

    def summary(self, db):
        workers = [dict(row) for row in db.execute('SELECT id,state,host FROM pool_node ORDER BY id')]
        batches = {batch.directory.name: {json.loads(row['config'])['id']: row['error'] or row['state']
                   for row in self.rows(db, batch.directory.name)} for batch in self.open_batches(db)}
        return {'nodes': workers, 'batches': batches, 'power': self.power(db), 'paused': self.paused(db)}

    @staticmethod
    def candidate(node, target, root=None):
        if root and target == root[0]:
            return {**node, 'root': root[1]}
        if root:
            directory = PurePosixPath(root[1])
            if directory.name != root[0]:
                raise StateError('Provide root explicitly for each batch with a custom runner layout')
            return {**node, 'root': str(directory.with_name(target))}
        return {**node, 'root': str(PurePosixPath(node['root']).parent / target)}

    def for_open(self, db, binding):
        by_id = {node['id']: node for node in binding['nodes']}
        base = binding['nodes'][0]['root']
        for row in db.execute("SELECT id,config,state FROM pool_node WHERE state='active' ORDER BY id"):
            if row['id'] not in by_id:
                by_id[row['id']] = self.candidate({**json.loads(row['config']), 'root': base, 'enabled': True},
                                                  binding['batch'])
        return list(by_id.values())

    def admit(self, db, source, node, roots, verify):
        if source.is_closed() or not self.member(db, source.directory.name) or self.power(db)['target']:
            raise StateError('Use an open pool batch outside the power lifecycle to add a node')
        node_inputs([node])
        if not all(re.fullmatch(r'\d{8}-\d{6}', name) and PurePosixPath(path).is_absolute()
                   for name, path in roots.items()):
            raise StateError('Each root override needs a batch ID and an absolute Linux path')
        node = {**node, 'shared_gpu_lock': True}
        row = db.execute('SELECT config,state,host FROM pool_node WHERE id=?', (node['id'],)).fetchone()
        if row and json.loads(row['config']) != physical(node):
            raise StateError('A registered SSH alias must keep its existing physical identity and configuration')
        if not row or row['state'] == 'retired':
            self.check_limit(db)
        batches = list(self.open_batches(db))
        if set(roots) - {batch.directory.name for batch in batches}:
            raise StateError('Root overrides must point to open pool batches')
        validated, failures = [], {}
        host = row['host'] if row else None
        for batch in batches:
            name = batch.directory.name
            old = next((json.loads(entry['config']) for entry in self.rows(db, name)
                        if json.loads(entry['config'])['id'] == node['id']), None)
            chosen = {**node, 'root': roots[name]} if name in roots else old or self.candidate(
                node, name, (source.directory.name, node['root']))
            if old and old['root'] != chosen['root']:
                raise StateError(f'{name}: keep the original runner root for this host')
            try:
                facts = verify(batch, chosen)
                if host and host != facts['host']:
                    raise StateError('Physical hostname differs from the verified host')
                host = facts['host']
                validated.append((name, chosen, None))
            except (OSError, RuntimeError, ValueError, KeyError, sqlite3.Error) as error:
                failures[name] = str(error)
                validated.append((name, chosen, str(error)))
        if len(failures) == len(batches):
            raise StateError(encode({'node': node['id'], 'failures': failures}))
        self.validate_host(db, node, host)
        if row:
            db.execute("UPDATE pool_node SET state='active',host=? WHERE id=?", (host, node['id']))
        else:
            db.execute("INSERT INTO pool_node VALUES (?,?,'active',?)", (node['id'], encode(physical(node)), host))
        for name, chosen, error in validated:
            # A transient validation failure must not erase the route for previously admitted leases.
            if error and db.execute("SELECT 1 FROM pool_binding WHERE batch=? AND node=? AND error IS NULL",
                                    (name, node['id'])).fetchone():
                continue
            self.save_binding(db, name, chosen, error)
        return {'node': node['id'], 'state': 'active', 'failures': failures}

    def remove(self, db, name, verify_source=None):
        if self.power(db)['target']:
            raise StateError('Pool membership is frozen during the power lifecycle')
        row = db.execute('SELECT state FROM pool_node WHERE id=?', (name,)).fetchone()
        if not row:
            raise StateError('Unknown pool node')
        if row['state'] == 'retired':
            return {'node': name, 'state': 'retired'}
        if row['state'] == 'active':
            if db.execute("SELECT count(*) FROM pool_node WHERE state='active'").fetchone()[0] <= 1:
                raise StateError('Keep at least one active host in the shared pool')
            db.execute("UPDATE pool_node SET state='draining' WHERE id=?", (name,))
        blockers = {batch.directory.name: reasons for batch in self.open_batches(db)
                    if (reasons := batch.retirement_blockers(name))}
        if blockers:
            return {'node': name, 'state': 'draining', 'blocked': blockers}
        if verify_source:
            try:
                verify_source(self.from_any_batch(db, name))
            except (OSError, RuntimeError, ValueError, KeyError, sqlite3.Error) as error:
                return {'node': name, 'state': 'draining', 'blocked': {'transfer': [str(error)]}}
        db.execute("UPDATE pool_node SET state='retired' WHERE id=?", (name,))
        return {'node': name, 'state': 'retired'}

    def capacity(self, db, batch, node, inventory):
        outstanding, readback = 0, 0
        for member in self.open_batches(db):
            if member.directory == batch.directory:
                continue
            with member.db(True) as other:
                other.execute('BEGIN')
                if (other.execute('SELECT 1 FROM node_block WHERE id=?', (node,)).fetchone() or
                        other.execute('SELECT 1 FROM attempt WHERE node=? AND phase IN (?,?,?)',
                                      (node, *ACTIVE)).fetchone()):
                    raise StateError(f'Node {node} is occupied or requires reconciliation in {member.directory.name}')
                _, packages = member.capacity_state(other, node)
                outstanding += sum(packages.values())
                unverified = other.execute('''SELECT q.facts FROM archive q JOIN attempt a
                    ON a.comparison=q.comparison AND a.number=q.number WHERE a.node=? AND q.receipt IS NULL''',
                    (node,))
                readback = max([readback, *packages.values(), *(json.loads(row[0])['size'] for row in unverified)])
        return {**inventory, 'shared_pending_bytes': outstanding, 'shared_readback_bytes': readback}

    def pin_host(self, db, node, host):
        row = db.execute('SELECT host FROM pool_node WHERE id=?', (node['id'],)).fetchone()
        if row['host'] and row['host'] != host:
            raise StateError('SSH route reached a different registered host')
        self.validate_host(db, node, host)
        db.execute('UPDATE pool_node SET host=? WHERE id=?', (host, node['id']))

    def power_nodes(self, db, power):
        configs = {}
        for name in power['batches']:
            for node in self.nodes(db, name):
                if node['id'] in power['participants']:
                    configs.setdefault(node['id'], node)
        return [configs[key] for key in power['participants']]

    def record_power(self, target, node=None, stage=None):
        with self.locked() as db:
            power = self.power(db)
            if power['target'] != target:
                raise StateError('Pool power target changed')
            if node is None:
                power['runtime_checked'] = True
            elif node not in power['participants']:
                raise StateError('Host is outside the pool power snapshot')
            elif not (stage == 'stopped' and power['nodes'].get(node) == 'cpu'):
                power['nodes'][node] = stage
            self.save_power(db, power)
            return power
