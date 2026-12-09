"""Shared admission and evidence for batches using the same two AutoDL hosts."""

from contextlib import closing, contextmanager
import hashlib
import json
from pathlib import PurePosixPath
import sqlite3

from batch_inputs import digest, validate_group
from state import ACTIVE, Batch, StateError, encode, safe_name, sha256


class Group:
    def __init__(self, batch, binding=None):
        self.batch = batch
        self.binding = binding if binding is not None else batch.binding()
        self.spec = self.binding.get('group')
        if self.spec:
            validate_group(self.binding)
            self.members = [Batch(batch.directory.parent / name) for name in self.spec['batches']]
            self.primary = self.members[0]
            self.path = self.primary.directory / 'group.sqlite3'

    def initialize(self):
        if not self.spec:
            return
        with closing(sqlite3.connect(self.path, timeout=30)) as db, db:
            db.executescript('''CREATE TABLE IF NOT EXISTS control (
                id INTEGER PRIMARY KEY CHECK(id=1), spec TEXT NOT NULL, mode TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS artifact (
                    name TEXT NOT NULL, node_scope TEXT NOT NULL, batch TEXT NOT NULL,
                    lease TEXT NOT NULL, facts TEXT NOT NULL, PRIMARY KEY(name, node_scope));''')
            db.execute('INSERT OR IGNORE INTO control VALUES (1,?,?)', (encode(self.spec), 'reference'))
            self.mode(db)
            self.bindings(complete=False)

    def connect(self):
        return closing(sqlite3.connect(self.path.as_uri() + '?mode=rw', uri=True, timeout=30))

    @contextmanager
    def locked(self):
        if not self.spec:
            yield None
            return
        with self.connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            self.mode(db)
            self.bindings()
            yield db

    def mode(self, db):
        row = db.execute('SELECT spec,mode FROM control WHERE id=1').fetchone()
        if not row or row[0] != encode(self.spec):
            raise StateError('The shared batch binding has changed')
        return row[1]

    @staticmethod
    def compatibility(binding):
        shared = ('source_remote', 'baseline', 'scene', 'scene_root', 'seed', 'input', 'evaluation', 'quark_root')
        return [binding[key] for key in shared] + [sorted(
            [{k: v for k, v in node.items() if k != 'root'} for node in binding['nodes']], key=lambda n: n['id'])]

    def bindings(self, complete=True):
        roots = set()
        for member in self.members:
            if not member.path.is_file() and not complete:
                continue
            if not member.path.is_file():
                raise StateError(f'Open shared batch {member.directory.name} first')
            binding = member.binding()
            if binding.get('group') != self.spec or self.compatibility(binding) != self.compatibility(self.binding):
                raise StateError(f'Shared inputs or nodes differ for batch {member.directory.name}')
            for node in binding['nodes']:
                identity = (node['id'], node['root'])
                if identity in roots:
                    raise StateError(f'Batch {member.directory.name} needs a separate runner root')
                roots.add(identity)

    def check_admission(self, db, identifier, node):
        if not self.spec:
            return
        mode = self.mode(db)
        if mode == 'paused':
            raise StateError('The three batches are paused pending the next instruction')
        if mode == 'reference' and (self.batch.directory != self.primary.directory
                or identifier != self.spec['reference'] or node != self.spec['reference_node']):
            raise StateError('Only the shared B0 reference is open for dispatch')
        if self.primary.status_power()['target']:
            raise StateError('The shared hosts are in the shutdown lifecycle')

    def capacity(self, node, inventory):
        if not self.spec:
            return inventory
        outstanding, readback = 0, 0
        for member in self.members:
            if member.directory == self.batch.directory:
                continue
            with member.db(True) as db:
                db.execute('BEGIN')
                if db.execute('SELECT 1 FROM node_block WHERE id=?', (node,)).fetchone() or db.execute(
                        'SELECT 1 FROM attempt WHERE node=? AND phase IN (?,?,?)', (node, *ACTIVE)).fetchone():
                    raise StateError(f'Node {node} is occupied or needs reconciliation in {member.directory.name}')
                _, packages = member.capacity_state(db, node)
                outstanding += sum(packages.values())
                for (facts,) in db.execute('''SELECT q.facts FROM archive q JOIN attempt a
                    ON q.comparison=a.comparison AND q.number=a.number WHERE a.node=? AND q.receipt IS NULL''', (node,)):
                    readback = max(readback, json.loads(facts)['size'])
                readback = max(readback, *packages.values()) if packages else readback
        return {**inventory, 'shared_pending_bytes': outstanding, 'shared_readback_bytes': readback}

    def requirements(self, item, declared):
        fixed = self.binding.get('item_requirements', {}).get(item, [])
        return sorted(set(fixed + declared))

    def available(self, db, names, node):
        timed = self.spec.get('same_node_artifacts', [])
        for name in names:
            safe_name(name)
            scope = node if name in timed else ''
            row = db.execute('SELECT batch,lease,facts FROM artifact WHERE name=? AND node_scope=?',
                             (name, scope)).fetchone()
            if not row:
                raise StateError(f'Waiting for verified input: {name}')
            batch, lease, facts = row
            if not lease:
                proof = json.loads(facts)
                path = self.batch.directory.parent / batch / proof['manifest']
                if not path.is_file() or digest(path) != proof['sha256']:
                    raise StateError(f'Frozen input manifest changed: {name}')

    def check_comparison(self, db, identifier, node):
        self.check_admission(db, identifier, node)
        if not self.spec:
            return
        with self.batch.db(True) as state:
            comparison = self.batch.comparison(state, identifier)
            request = json.loads(comparison['request'])
        if self.mode(db) == 'reference' and (comparison['exp'] != self.spec['reference_family'] or
                comparison['item'] is not None or comparison['reference'] is not None or
                request['commit'] != self.binding['baseline'] or
                request['config'] != self.batch.frozen_config(self.binding) or
                request.get('save_steps') != [3500, 20000] or request.get('runtime_benchmark') is not True or
                set(request) != {'commit', 'variant', 'config', 'save_steps', 'runtime_benchmark'}):
            raise StateError('The prepared comparison is not the frozen, full B0 reference')
        self.available(db, self.requirements(comparison['item'], request.get('requires', [])), node)

    def guard_reclaim(self, db, lease):
        if self.spec and db.execute('SELECT 1 FROM artifact WHERE batch=? AND lease=?',
                (self.batch.directory.name, lease)).fetchone():
            raise StateError('The source is retained as shared evidence')

    def freeze_manifest(self, db, name, path):
        safe_name(name)
        if name not in self.spec.get('frozen_manifests', []):
            raise StateError('This evidence name requires a measured run artifact')
        path = (self.batch.directory / path).resolve(strict=True)
        relative = path.relative_to(self.batch.directory)
        if not path.is_file() or not path.stat().st_size:
            raise StateError('Supply a non-empty manifest in the current batch directory')
        facts = encode({'manifest': relative.as_posix(), 'sha256': digest(path)})
        record = (self.batch.directory.name, '', facts)
        db.execute('INSERT OR IGNORE INTO artifact VALUES (?,?,?,?,?)', (name, '', *record))
        if db.execute('SELECT batch,lease,facts FROM artifact WHERE name=? AND node_scope=?',
                      (name, '')).fetchone() != record:
            raise StateError(f'Artifact {name} already identifies different evidence')
        return json.loads(facts)

    def publish(self, db, lease, evidence, *, reference=False):
        row, node = self.batch.run_request(lease)
        if row['phase'] != 'finished' or row['verdict'] != 'valid':
            raise StateError('Publish only independently settled evidence')
        request = json.loads(row['request'])
        receipt = next((receipt for key, _, receipt in self.batch.transfers() if key == lease), None)
        if not receipt:
            raise StateError('Shared evidence requires a verified archive receipt')
        with self.batch.db(True) as state:
            if state.execute('SELECT 1 FROM reclaim WHERE lease=?', (lease,)).fetchone():
                raise StateError('The source is already reserved for reclamation')
        if reference:
            required = {'b0-resume-3500', 'b0-resume-20000', 'b0-model', 'b0-summary', 'b0-selected-resume',
                        'b0-control-counts', 'b0-evaluation', 'b0-benchmark'}
            if (self.batch.directory != self.primary.directory or row['comparison'] != self.spec['reference'] or
                    self.mode(db) not in ('reference', 'paused') or not required <= evidence.keys() or
                    evidence.keys() - required - {'b0-recovery'}):
                raise StateError('B0 completion requires both replay boundaries, model and measured outputs')
        elif any(name.startswith('b0-') for name in evidence):
            raise StateError('Publish B0 artifacts via the reference completion operation')
        if not evidence:
            raise StateError('Select one or more sealed artifacts')
        root = PurePosixPath(node['root'], 'runs', request['relative'])
        timed = self.spec.get('same_node_artifacts', [])
        for name, fact in evidence.items():
            safe_name(name)
            path = PurePosixPath(fact['path'])
            if root not in path.parents or '..' in path.parts or type(fact['size']) is not int or fact['size'] <= 0:
                raise StateError('Shared artifacts must belong to the settled run')
            sha256(fact['sha256'])
            details = encode({**fact, 'node': node['id'], 'comparison': row['comparison'],
                              'commit': request['commit'],
                              'config_sha256': hashlib.sha256(encode(request['config']).encode()).hexdigest(),
                              'window': {key: request[key] for key in ('stop_after', 'save_steps', 'resume_lease',
                                         'runtime_benchmark', 'deployment') if key in request},
                              'input': request['input'], 'archive': receipt})
            scope = node['id'] if name in timed else ''
            db.execute('INSERT OR IGNORE INTO artifact VALUES (?,?,?,?,?)',
                       (name, scope, self.batch.directory.name, lease, details))
            if db.execute('SELECT batch,lease,facts FROM artifact WHERE name=? AND node_scope=?',
                          (name, scope)).fetchone() != (
                    self.batch.directory.name, lease, details):
                raise StateError(f'Artifact {name} already identifies different evidence')
        if reference:
            db.execute("UPDATE control SET mode='paused' WHERE id=1")

    def summary(self, db):
        artifacts = {name + ('@' + scope if scope else ''): {'batch': batch, 'lease': lease, **json.loads(facts)}
                     for name, scope, batch, lease, facts in db.execute(
                         'SELECT name,node_scope,batch,lease,facts FROM artifact ORDER BY name,node_scope')}
        registered = {row[0] for row in db.execute('SELECT DISTINCT name FROM artifact')}
        batches = []
        for member in self.members:
            status = member.status()
            by_item = member.binding().get('item_requirements', {})
            prepared = {cmp['item'] for family in status['families'] for cmp in family['comparisons']}
            batches.append({'batch': member.directory.name, 'families': len(status['families']),
                            'items': sum(len(f['items']) for f in status['families']),
                            'allowance': sum(f['allowance'] for f in status['families']),
                            'pending_implementation_or_preparation': sum(
                                item['outcome'] is None and item['id'] not in prepared
                                for f in status['families'] for item in f['items']),
                            'waiting_for_authorization': [f['exp'] for f in status['families'] if not f['allowance']],
                            'waiting_for_input': {item: sorted(set(names) - registered)
                                                  for item, names in by_item.items() if set(names) - registered},
                            'attempts': status['attempts']})
        return {'mode': self.mode(db), 'batches': batches, 'artifacts': artifacts}
