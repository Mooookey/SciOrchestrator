"""Persistent, transactional state for one HER-GF acceleration batch."""

from contextlib import closing, contextmanager
from datetime import datetime
import json
from pathlib import Path, PurePosixPath
import re
import sqlite3
from uuid import uuid4

from batch_inputs import digest, inputs


class StateError(ValueError):
    pass


class CapacityChanged(StateError):
    pass


ACTIVE = ('leased', 'running', 'unknown')
TERMINAL = ('finished', 'failed', 'evaluation_needed')
ROLES = ('code', 'review', 'execute', 'analysis')
BASELINE = 'f87f6daf05268377b2b9f57c7aaac6eff4c3abfe'
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS family (
    exp TEXT PRIMARY KEY, folder TEXT NOT NULL, card TEXT NOT NULL, allowance INTEGER NOT NULL,
    version INTEGER NOT NULL DEFAULT 0, owner TEXT, role TEXT, handoff TEXT, author TEXT
);
CREATE TABLE IF NOT EXISTS item (
    exp TEXT REFERENCES family, id TEXT, outcome TEXT, evidence TEXT, PRIMARY KEY(exp,id)
);
CREATE TABLE IF NOT EXISTS session (
    id TEXT PRIMARY KEY, exp TEXT REFERENCES family, role TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS comparison (
    id TEXT PRIMARY KEY, exp TEXT NOT NULL REFERENCES family, item TEXT,
    request TEXT NOT NULL, reference TEXT REFERENCES comparison,
    reserved INTEGER NOT NULL DEFAULT 0, valid INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY(exp,item) REFERENCES item(exp,id)
);
CREATE TABLE IF NOT EXISTS attempt (
    comparison TEXT REFERENCES comparison, number INTEGER, node TEXT NOT NULL,
    lease TEXT UNIQUE NOT NULL, phase TEXT NOT NULL, request TEXT NOT NULL,
    sequence INTEGER NOT NULL DEFAULT 0, result TEXT, verdict TEXT, evidence TEXT,
    PRIMARY KEY(comparison,number)
);
CREATE UNIQUE INDEX IF NOT EXISTS active_node ON attempt(node)
    WHERE phase IN ('leased','running','unknown');
CREATE TABLE IF NOT EXISTS archive (
    comparison TEXT, number INTEGER, id TEXT UNIQUE NOT NULL, facts TEXT NOT NULL, receipt TEXT,
    PRIMARY KEY(comparison,number),
    FOREIGN KEY(comparison,number) REFERENCES attempt(comparison,number)
);
CREATE TABLE IF NOT EXISTS reclaim (
    lease TEXT PRIMARY KEY REFERENCES attempt(lease), finished INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS node_block (id TEXT PRIMARY KEY, reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS stage_handoff (
    exp TEXT REFERENCES family, stage TEXT, subject TEXT, path TEXT NOT NULL,
    PRIMARY KEY(exp,stage,subject)
);
"""


def encode(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def safe_name(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,95}', value):
        raise StateError('Invalid identifier')
    return value


def timestamp_id(value):
    if not re.fullmatch(r'\d{8}-\d{6}', value):
        raise StateError('Use a Beijing batch ID in YYYYMMDD-HHmmss format')
    datetime.strptime(value, '%Y%m%d-%H%M%S')
    return value


def sha256(value):
    if not re.fullmatch(r'[0-9a-f]{64}', value):
        raise StateError('Invalid SHA-256')
    return value


def process_cards(root):
    for card in sorted(root.glob('EXP*/执行单.md')):
        exp = card.parent.name.split('_')[0]
        text = card.read_text(encoding='utf-8')
        count, allowance = map(int, re.search(r'初始配额 N = (\d+)，有效尝试上限 = (\d+)', text).groups())
        table = re.search(r'^\| 计划项 \|[^\n]+\n\|[^\n]+\n((?:\|[^\n]+\n)+)', text, re.M)
        items = [line.split('|')[1].strip() for line in table[1].splitlines()] if table else []
        if count != len(items) or allowance != (3 * count) // 2 or len(set(items)) != count:
            raise StateError(f'Execution card and quota disagree: {exp}')
        yield (exp, card.parent.name, str(card), allowance), items


class Batch:
    def __init__(self, directory):
        self.directory = Path(directory).resolve()
        self.path = self.directory / 'state.sqlite3'

    def db(self, readonly=False):
        if not self.path.is_file() and readonly:
            raise StateError('Batch database is missing')
        db = sqlite3.connect(self.path.as_uri() + '?mode=' + ('ro' if readonly else 'rw'),
                             uri=True, timeout=15)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys=ON')
        return closing(db)

    @contextmanager
    def write(self):
        with self.db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            if self.meta(db, 'closed'):
                raise StateError('Batch is closed')
            yield db

    @staticmethod
    def meta(db, key):
        return json.loads(db.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()[0])

    def initialize(self, binding, cards):
        modern = 'plan_ref' in binding
        if binding['batch'] != self.directory.name or (not modern and binding['baseline'] != BASELINE):
            raise StateError('Binding batch or baseline differs from the execution specification')
        timestamp_id(binding['batch'])
        if modern:
            _, matrix, imported, config_hash, matrix_hash = inputs(self.directory, binding)
        else:
            for field in ('plan', 'config'):
                if not (self.directory / binding[field]).is_file():
                    raise StateError(f'Batch {field} file is missing')
            imported = list(process_cards(cards))
        if not modern and (sum(bool(items) for _, items in imported), sum(len(items) for _, items in imported),
                sum(f[-1] for f, _ in imported)) != (18, 73, 105):
            raise StateError('Execution cards differ from the authorized batch scope')
        with closing(sqlite3.connect(self.path, timeout=15)) as db, db:
            db.execute('PRAGMA foreign_keys=ON')
            db.executescript(SCHEMA)
            db.execute('BEGIN IMMEDIATE')
            old = db.execute("SELECT value FROM meta WHERE key='binding'").fetchone()
            if old:
                if old[0] != encode(binding):
                    raise StateError('An existing batch has a different binding')
                if modern and self.meta(db, 'input_hashes') != [config_hash, matrix_hash]:
                    raise StateError('Batch configuration or execution matrix changed')
                self.ensure_comparison_nodes(db, json.loads(old[0]))
                return
            self.ensure_comparison_nodes(db, binding)
            db.executemany('INSERT INTO meta VALUES (?,?)', [('binding', encode(binding)), ('closed', 'false')])
            if modern:
                db.executemany('INSERT INTO meta VALUES (?,?)', [
                    ('input_hashes', encode([config_hash, matrix_hash])),
                    ('dependencies', encode({f['id']: f.get('depends_on', []) for f in matrix['families']})),
                    ('plan_sections', encode({f['id']: f['plan'] for f in matrix['families']})),
                    ('power', encode({'target': None, 'nodes': {}})),
                ])
            for fields, items in imported:
                db.execute('INSERT INTO family(exp,folder,card,allowance) VALUES (?,?,?,?)', fields)
                db.executemany('INSERT INTO item(exp,id) VALUES (?,?)', [(fields[0], item) for item in items])

    @staticmethod
    def ensure_comparison_nodes(db, binding):
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='comparison_node'").fetchone():
            return
        db.execute('''CREATE TABLE comparison_node (comparison TEXT REFERENCES comparison, node TEXT,
                       PRIMARY KEY(comparison,node))''')
        nodes = [node['id'] for node in binding['nodes'] if node['enabled']]
        if len(nodes) == 1:
            db.execute('INSERT INTO comparison_node SELECT id,? FROM comparison', (nodes[0],))
        else:
            db.execute('INSERT OR IGNORE INTO comparison_node SELECT comparison,node FROM attempt')

    def add_node(self, node):
        with self.write() as db:
            binding = self.meta(db, 'binding')
            self.ensure_comparison_nodes(db, binding)
            for current in binding['nodes']:
                if current == node:
                    return binding
                if any(current[key] == node[key] for key in ('id', 'gpu_uuid', 'route', 'transfer_instance')):
                    raise StateError('Node ID, route, GPU UUID and transfer instance must be unique')
            binding['nodes'].append(node)
            if 'future_nodes_pending' in binding:
                binding['future_nodes_pending'] = max(0, binding['future_nodes_pending'] - 1)
            db.execute("UPDATE meta SET value=? WHERE key='binding'", (encode(binding),))
            return binding

    def binding(self):
        with self.db(True) as db:
            return self.meta(db, 'binding')

    def evidence(self, name):
        path = (self.directory / name).resolve()
        if not path.is_relative_to(self.directory) or not path.is_file():
            raise StateError('Save evidence inside the batch directory before publishing its pointer')
        return path.relative_to(self.directory).as_posix()

    @staticmethod
    def family(db, exp):
        value = db.execute('SELECT * FROM family WHERE exp=?', (exp,)).fetchone()
        if not value:
            raise StateError(f'Unknown family {exp}')
        return value

    @staticmethod
    def comparison(db, identifier):
        row = db.execute('SELECT * FROM comparison WHERE id=?', (identifier,)).fetchone()
        if not row:
            raise StateError(f'Unknown comparison {identifier}')
        return row

    @staticmethod
    def attempt(db, lease):
        row = db.execute('SELECT * FROM attempt WHERE lease=?', (lease,)).fetchone()
        if not row:
            raise StateError('Unknown lease')
        return row

    @staticmethod
    def current(family, session, version, role):
        if not session or (family['owner'], family['version'], family['role']) != (session, version, role):
            raise StateError('Family ownership or version changed')

    def bind_root(self, session):
        with self.write() as db:
            db.execute("INSERT OR IGNORE INTO session VALUES (?,NULL,'root')", (session,))
            if db.execute('SELECT role FROM session WHERE id=?', (session,)).fetchone()['role'] != 'root':
                raise StateError('This session has a different role')

    def assign(self, exp, role, session, version):
        if role not in ROLES or not session:
            raise StateError('Invalid family role or session')
        with self.write() as db:
            family = self.family(db, exp)
            if not family['allowance'] or family['version'] != version or family['owner']:
                raise StateError('Family is unauthorized, already assigned, or version changed')
            existing = db.execute('SELECT exp,role FROM session WHERE id=?', (session,)).fetchone()
            if existing and tuple(existing) != (exp, role):
                raise StateError('Use a fresh session for a different family or role')
            db.execute('INSERT OR IGNORE INTO session VALUES (?,?,?)', (session, exp, role))
            db.execute('UPDATE family SET owner=?,role=?,version=version+1 WHERE exp=?', (session, role, exp))
            return dict(self.family(db, exp))

    def bind_archive(self, session):
        with self.write() as db:
            db.execute("DELETE FROM session WHERE role='archive'")
            db.execute("INSERT INTO session VALUES (?,NULL,'archive')", (session,))

    @staticmethod
    def attempt_subject(attempt):
        return PurePosixPath(json.loads(attempt['request'])['relative']).name

    def save_handoff(self, db, family, stage, subject, path):
        root = PurePosixPath('handoffs', family['folder'])
        if stage in ('start', 'finished'):
            expected = root / 'execution' / subject / (stage + '.md')
        else:
            expected = root / stage / (subject + '.md')
        if path != expected.as_posix():
            raise StateError(f'Expected {expected}')
        db.execute('INSERT OR REPLACE INTO stage_handoff VALUES (?,?,?,?)',
                   (family['exp'], stage, subject, path))

    def handoff(self, exp, session, version, path, commit=None, lease=None, stage=None, approved=False):
        path = self.evidence(path)
        with self.write() as db:
            family = self.family(db, exp)
            self.current(family, session, version, family['role'])
            if 'plan_ref' in self.meta(db, 'binding'):
                role = family['role']
                if role in ('code', 'review'):
                    if not re.fullmatch(r'[a-f0-9]{40}', commit or ''):
                        raise StateError('Handoff requires the full commit SHA')
                    stage, subject = ('implementation' if role == 'code' else 'review'), commit
                elif role == 'analysis' and not lease:
                    stage, subject = 'analysis', 'family'
                else:
                    attempt = self.attempt(db, lease)
                    if self.comparison(db, attempt['comparison'])['exp'] != exp:
                        raise StateError('Handoff belongs to a different family')
                    if role == 'execute':
                        if stage not in ('start', 'finished'):
                            raise StateError('Specify start or finished for execution handoff')
                        if stage == 'finished' and attempt['phase'] not in TERMINAL:
                            raise StateError('Attempt has no terminal event')
                    else:
                        stage = 'analysis'
                    subject = self.attempt_subject(attempt)
                self.save_handoff(db, family, stage, subject, path)
                if approved:
                    if role != 'review' or not db.execute(
                            "SELECT 1 FROM stage_handoff WHERE exp=? AND stage='implementation' AND subject=?",
                            (exp, commit)).fetchone():
                        raise StateError('Approval requires the independent review role and implementation handoff')
                    db.execute("INSERT OR REPLACE INTO stage_handoff VALUES (?,'approved',?,?)",
                               (exp, commit, path))
                if stage == 'start':
                    return dict(family)
            db.execute('UPDATE family SET owner=NULL,role=NULL,version=version+1,handoff=?,author=? WHERE exp=?',
                       (path, session, exp))
            return dict(self.family(db, exp))

    def archive_handoff(self, lease, path, session):
        path = self.evidence(path)
        with self.write() as db:
            if not db.execute("SELECT 1 FROM session WHERE id=? AND role='archive'", (session,)).fetchone():
                raise StateError('Use the registered batch archive session')
            attempt = self.attempt(db, lease)
            family = self.family(db, self.comparison(db, attempt['comparison'])['exp'])
            self.save_handoff(db, family, 'archive', self.attempt_subject(attempt), path)

    def prepare(self, *, identifier, exp, item, reference, commit, config, variant, node=None,
                previous_commit=None, **options):
        safe_name(identifier)
        safe_name(variant)
        if not re.fullmatch(r'[0-9a-f]{40}', commit):
            raise StateError('Use a full Git commit SHA')
        if previous_commit is not None and (not isinstance(previous_commit, str) or
                                            not re.fullmatch(r'[0-9a-f]{40}', previous_commit)):
            raise StateError('Use a full previous Git commit SHA')
        if item is not None and not reference:
            raise StateError('A variant needs an explicit reference comparison')
        binding = self.binding()
        if config['seed'] != binding['seed'] or config['data']['root'] != binding['scene_root']:
            raise StateError('Scene or seed differs from the batch binding')
        data = json.loads((self.directory / binding['config']).read_text(encoding='utf-8-sig'))['data']
        if config['data'] != data or config['eval'] != binding['evaluation']:
            raise StateError('Data and evaluation definitions are fixed for this batch')
        allowed = {'stop_after', 'runtime_benchmark', 'resume_lease', 'expected_bytes', 'package_bytes',
                   'depends_on', 'deployment', 'local_only', 'save_steps'}
        if options.keys() - allowed:
            raise StateError('Unknown run options')
        save_steps = options.get('save_steps', [])
        if not isinstance(save_steps, list) or any(type(step) is not int or step <= 0 for step in save_steps):
            raise StateError('save_steps must be a list of completed positive training steps')
        if save_steps:
            options['save_steps'] = sorted(set(save_steps))
        else:
            options.pop('save_steps', None)
        if options.get('deployment') and 'plan_ref' not in binding and exp != 'EXP20':
            raise StateError('Use fixed deployed models only for EXP20')
        if options.get('local_only') and (not options.get('stop_after') or options.get('deployment')):
            raise StateError('A local-only run requires an explicit training window')
        for name in ('expected_bytes', 'package_bytes'):
            if name in options and (type(options[name]) is not int or options[name] <= 0):
                raise StateError(f'{name} must be a positive integer')
        payload = {'commit': commit, 'variant': variant, 'config': config, **options}
        serialized = encode(payload)
        with self.write() as db:
            current_binding = self.meta(db, 'binding')
            if 'plan_ref' in current_binding:
                if digest(self.directory / current_binding['config']) != self.meta(db, 'input_hashes')[0]:
                    raise StateError('Frozen batch config changed')
                if commit != current_binding['baseline'] and not db.execute(
                        "SELECT 1 FROM stage_handoff WHERE exp=? AND stage='approved' AND subject=?",
                        (exp, commit)).fetchone():
                    raise StateError('Commit has no approved independent review')
            self.ensure_comparison_nodes(db, current_binding)
            if node is None:
                enabled = [entry['id'] for entry in current_binding['nodes'] if entry['enabled']]
                if len(enabled) != 1:
                    raise StateError('Select a node to prepare this comparison')
                node = enabled[0]
            self.node(db, node)
            if not self.family(db, exp)['allowance']:
                raise StateError('Family is waiting for user instructions')
            if item is not None and not db.execute('SELECT 1 FROM item WHERE exp=? AND id=?',
                                                   (exp, item)).fetchone():
                raise StateError('This plan item is unauthorized')
            if reference:
                original = self.comparison(db, reference)
                if original['exp'] != exp:
                    raise StateError('Reference must be registered in the same family')
                baseline = json.loads(original['request'])
                for key in ('stop_after', 'resume_lease', 'runtime_benchmark', 'deployment', 'local_only', 'save_steps'):
                    if baseline.get(key) != payload.get(key):
                        raise StateError(f'Reference has a different {key} boundary')
            for dependency in options.get('depends_on', []):
                self.comparison(db, dependency)
            self.require_sources(db, payload, node)
            old = db.execute('SELECT * FROM comparison WHERE id=?', (identifier,)).fetchone()
            if old:
                prior = json.loads(old['request'])
                if (old['exp'], old['item'], old['reference'], prior['variant']) != (exp, item, reference, variant):
                    raise StateError('Comparison identity is already bound to different inputs')
                if old['request'] != serialized:
                    if previous_commit is None or prior['commit'] != previous_commit or commit == previous_commit:
                        raise StateError('Comparison inputs differ from the expected previous commit')
                    if old['valid'] or old['reserved'] or db.execute(
                            'SELECT 1 FROM attempt WHERE comparison=?', (identifier,)).fetchone():
                        raise StateError('A comparison with an attempt cannot be prepared with different inputs')
                    db.execute('UPDATE comparison SET request=? WHERE id=?', (serialized, identifier))
                    db.execute('DELETE FROM comparison_node WHERE comparison=?', (identifier,))
            else:
                if previous_commit is not None:
                    raise StateError('There is no previous preparation to replace')
                for row in db.execute('SELECT request FROM comparison WHERE exp=?', (exp,)):
                    if json.loads(row['request'])['variant'].casefold() == variant.casefold():
                        raise StateError('Variant directory is already assigned in this family')
                db.execute('INSERT INTO comparison(id,exp,item,reference,request) VALUES (?,?,?,?,?)',
                           (identifier, exp, item, reference, serialized))
            db.execute('INSERT OR IGNORE INTO comparison_node VALUES (?,?)', (identifier, node))
            return dict(self.comparison(db, identifier))

    @staticmethod
    def budget(db, exp):
        return db.execute("""SELECT coalesce(sum(valid),0),coalesce(sum(reserved),0)
                             FROM comparison WHERE exp=? AND item IS NOT NULL""", (exp,)).fetchone()

    @staticmethod
    def pending_items(db, exp):
        return {row[0] for row in db.execute(
            """SELECT id FROM item i WHERE exp=? AND outcome IS NULL AND NOT EXISTS
               (SELECT 1 FROM comparison c WHERE c.exp=i.exp AND c.item=i.id AND c.reserved=1)""", (exp,))}

    @staticmethod
    def node(db, identifier):
        binding = Batch.meta(db, 'binding')
        for node in binding['nodes']:
            if node['id'] == identifier and node['enabled']:
                return node
        raise StateError('Node is offline or not bound')

    @staticmethod
    def references_run(request, lease, root):
        if request.get('resume_lease') == lease:
            return 'Resume'
        deployment = request.get('deployment')
        if deployment and root in PurePosixPath(deployment['model']).parents:
            return 'Deployment'
        return None

    @staticmethod
    def run_root(db, attempt):
        node = Batch.node(db, attempt['node'])
        relative = json.loads(attempt['request'])['relative']
        return PurePosixPath(node['root'], 'runs', relative)

    def require_sources(self, db, request, node):
        if resume := request.get('resume_lease'):
            if self.attempt(db, resume)['node'] != node:
                raise StateError('Resume must use the original node')
            if db.execute('SELECT 1 FROM reclaim WHERE lease=?', (resume,)).fetchone():
                raise StateError('Resume source is being reclaimed or has already been released')
        if request.get('deployment'):
            for source in db.execute('SELECT a.* FROM reclaim r JOIN attempt a ON a.lease=r.lease WHERE a.node=?',
                                     (node,)):
                if self.references_run(request, source['lease'], self.run_root(db, source)):
                    raise StateError('Deployment source is being reclaimed or has already been released')

    @staticmethod
    def capacity_state(db, node):
        generation = tuple(db.execute('SELECT count(*),coalesce(sum(sequence),0) FROM attempt WHERE node=?',
                                      (node,)).fetchone())
        packages = {row['lease']: json.loads(row['request'])['package_bytes'] for row in db.execute(
            """SELECT a.lease,a.request FROM attempt a LEFT JOIN archive q
               ON q.comparison=a.comparison AND q.number=a.number
               WHERE a.node=? AND q.id IS NULL AND
                   (a.phase='finished' OR (a.phase='evaluation_needed' AND a.verdict IS NULL))""", (node,))}
        return generation, packages

    def capacity_snapshot(self, node):
        with self.db(True) as db:
            db.execute('BEGIN')
            return self.capacity_state(db, node)

    def block(self, node, reason):
        with self.write() as db:
            self.node(db, node)
            if reason:
                db.execute('INSERT OR REPLACE INTO node_block VALUES (?,?)', (node, reason))
            else:
                if db.execute("SELECT 1 FROM attempt WHERE node=? AND phase='unknown'", (node,)).fetchone():
                    raise StateError('Reconcile the unknown lease before unblocking the node')
                db.execute('DELETE FROM node_block WHERE id=?', (node,))

    def failed_training_origin(self, db, comparison, spec, node, lease, source_commit):
        source = self.attempt(db, lease)
        if (source['node'], source['phase'], source['verdict']) != (node, 'failed', 'failed') or (
                json.loads(source['result'] or '{}').get('stage') != 'train'):
            raise StateError('Training recovery requires a settled failed training attempt on this node')
        previous = json.loads(source['request'])
        if source['comparison'] != comparison['id']:
            origin = self.comparison(db, source['comparison'])
            same_item = comparison['item'] and all(origin[key] == comparison[key]
                                                    for key in ('exp', 'item', 'reference'))
            same_inputs = all(spec.get(key) == previous.get(key) for key in
                              ('config', 'stop_after', 'local_only', 'runtime_benchmark', 'deployment'))
            if not (same_item and same_inputs and not origin['valid'] and
                    source_commit == previous['commit'] and source_commit != spec['commit']):
                raise StateError('A repair comparison requires the explicit source commit and matching inputs')
        elif source_commit is not None or previous['commit'] != spec['commit']:
            raise StateError('Training recovery source commit differs from the prepared comparison')
        self.require_sources(db, {'resume_lease': lease}, node)
        return previous

    def claim(self, identifier, node, session, version, inventory, capacity,
              retry_evaluation=None, rerun=False, expected_bytes=None, package_bytes=None,
              resume_failed=None, resume_source_commit=None):
        with self.write() as db:
            binding = self.meta(db, 'binding')
            modern = 'plan_ref' in binding
            if modern and self.meta(db, 'power')['target']:
                raise StateError('Batch has drained GPU work')
            cmp = self.comparison(db, identifier)
            family = self.family(db, cmp['exp'])
            self.current(family, session, version, 'execute')
            configured = self.node(db, node)
            self.ensure_comparison_nodes(db, self.meta(db, 'binding'))
            if db.execute('SELECT 1 FROM node_block WHERE id=?', (node,)).fetchone():
                raise StateError('Node requires reconciliation')
            if not inventory['gpu_idle'] or db.execute(
                    "SELECT 1 FROM attempt WHERE node=? AND phase IN ('leased','running','unknown')",
                    (node,)).fetchone():
                raise StateError('GPU is already occupied')
            if modern and any(db.execute('SELECT 1 FROM item WHERE exp=? AND outcome IS NULL', (exp,)).fetchone()
                              for exp in self.meta(db, 'dependencies')[cmp['exp']]):
                raise StateError('Family dependencies are not covered')
            spec = json.loads(cmp['request'])
            if not db.execute('SELECT 1 FROM comparison_node WHERE comparison=? AND node=?',
                              (identifier, node)).fetchone():
                raise StateError('Comparison must be prepared on the selected node')
            self.require_sources(db, spec, node)
            for dependency in spec.get('depends_on', []):
                if not self.comparison(db, dependency)['valid']:
                    raise StateError(f'Required comparison {dependency} has no valid evidence')
            if cmp['reference'] and not db.execute(
                    """SELECT 1 FROM comparison c JOIN attempt a ON c.id=a.comparison
                       WHERE c.id=? AND a.node=? AND a.verdict='valid'""",
                    (cmp['reference'], node)).fetchone():
                raise StateError('Matching reference must be validated on the selected node')
            if retry_evaluation:
                attempt = self.attempt(db, retry_evaluation)
                if (attempt['comparison'], attempt['node'], attempt['phase'], attempt['verdict']) != (
                        identifier, node, 'evaluation_needed', None):
                    raise StateError('This attempt cannot resume evaluation on the selected node')
            else:
                if cmp['valid'] and not rerun:
                    raise StateError('Comparison is already valid')
                if db.execute(
                        'SELECT 1 FROM attempt WHERE comparison=? AND verdict IS NULL', (identifier,)).fetchone():
                    raise StateError('Prior attempt requires reconciliation, evaluation retry or analysis')
            if resume_failed is not None:
                if retry_evaluation or rerun or spec.get('deployment'):
                    raise StateError('Training recovery needs a separate training attempt')
                origin = self.failed_training_origin(db, cmp, spec, node, resume_failed, resume_source_commit)
            elif resume_source_commit is not None:
                raise StateError('A recovery source commit requires the failed training lease')
            # Existing run and outbox bytes are already deducted from filesystem free space.
            estimates = json.loads(attempt['request']) if retry_evaluation else spec
            overrides = {'expected_bytes': expected_bytes, 'package_bytes': package_bytes}
            if retry_evaluation and any(value is not None for value in overrides.values()):
                raise StateError('Evaluation retry retains the original attempt capacity estimates')
            capacity_bytes = {}
            for name, override in overrides.items():
                estimated = estimates.get(name, configured[name])
                if type(estimated) is not int or estimated <= 0:
                    raise StateError(f'{name} must be a positive integer')
                if override is not None and (type(override) is not int or override < estimated):
                    raise StateError(f'{name} must be an integer at least as large as the prepared estimate')
                capacity_bytes[name] = estimated if override is None else override
            additional = capacity_bytes['expected_bytes']
            package = capacity_bytes['package_bytes']
            current_capacity = self.capacity_state(db, node)
            if current_capacity != capacity:
                raise CapacityChanged('Node capacity reservations changed during the probe')
            _, queued = current_capacity
            queued_packages = sum(size for lease, size in queued.items() if lease != retry_evaluation)
            required = additional + package + queued_packages + configured['reserve_bytes']
            if modern:
                readback = db.execute("""SELECT facts FROM archive q JOIN attempt a
                    ON a.comparison=q.comparison AND a.number=q.number WHERE a.node=? AND q.receipt IS NULL""",
                                      (node,))
                required += max([package, *queued.values(), *(json.loads(r[0])['size'] for r in readback)])
            available = inventory['free_bytes']
            if available < required:
                raise StateError(f'Insufficient space on {node}: available={available}, required={required}, '
                                 f'run={additional}, package={package}, pending={queued_packages}, '
                                 f'headroom={configured["reserve_bytes"]} bytes')
            if cmp['item'] and not (cmp['valid'] or cmp['reserved']):
                used, reserved = self.budget(db, cmp['exp'])
                remaining = self.pending_items(db, cmp['exp'])
                if used + reserved + 1 + len(remaining - {cmp['item']}) > family['allowance']:
                    raise StateError('Family quota or capacity reserved for outstanding plan items')
                db.execute('UPDATE comparison SET reserved=1 WHERE id=?', (identifier,))
            if retry_evaluation:
                db.execute("UPDATE attempt SET phase='leased' WHERE lease=?", (retry_evaluation,))
                return {**json.loads(attempt['request']), 'retry_evaluation': True}
            number = db.execute('SELECT coalesce(max(number),0)+1 FROM attempt WHERE comparison=?',
                                (identifier,)).fetchone()[0]
            lease = uuid4().hex
            binding = self.meta(db, 'binding')
            run = f"{spec['variant']}-a{number:02d}"
            relative = PurePosixPath(binding['batch'], family['folder'], 'scenes', binding['scene'], run)
            request = {**spec, 'batch': binding['batch'], 'exp': cmp['exp'], 'item': cmp['item'],
                       'lease': lease, 'node': node, 'comparison': identifier,
                       'baseline': binding['baseline'], 'attempt': number, 'relative': relative.as_posix(),
                       'package_bytes': package, 'expected_bytes': additional,
                       'source_remote': binding['source_remote'], 'input': binding['input']}
            if modern:
                request.update(archive_mode='drive', folder=family['folder'], scene=binding['scene'],
                               seed=binding['seed'], scene_root=binding['scene_root'])
            else:
                request['gpu'] = configured['gpu']
            if resume_failed is not None:
                if origin['input'] != request['input']:
                    raise StateError('Training recovery data identity differs')
                request.update(resume_lease=resume_failed, resume_relative=origin['relative'],
                               resume_source_commit=origin['commit'])
            elif resume := request.get('resume_lease'):
                source = self.attempt(db, resume)
                previous = json.loads(source['request'])
                if source['verdict'] not in ('failed', 'invalid', 'valid') or source['node'] != node or (
                        previous['commit'], previous['input']) != (spec['commit'], request['input']):
                    raise StateError('Resume source does not match this node, commit and data identity')
                request['resume_relative'] = previous['relative']
            db.execute("""INSERT INTO attempt(comparison,number,node,lease,phase,request)
                          VALUES (?,?,?,?,?,?)""", (identifier, number, node, lease, 'leased', encode(request)))
            return request

    def observe(self, lease, events, reachable=True, runner_status=None):
        with self.write() as db:
            attempt = self.attempt(db, lease)
            if not reachable:
                if attempt['phase'] in ACTIVE:
                    db.execute("UPDATE attempt SET phase='unknown' WHERE lease=?", (lease,))
                return dict(self.attempt(db, lease))
            phase, seq, result = attempt['phase'], attempt['sequence'], attempt['result']
            if phase in ('unknown', 'leased') and runner_status == 'running':
                phase = 'running'
            elif phase == 'unknown':
                phase = 'leased'
            for event in events:
                if event['lease'] != lease:
                    raise StateError('Event belongs to a different lease')
                if event['seq'] <= seq:
                    continue
                if event['seq'] != seq + 1:
                    raise StateError('Event cursor has a gap')
                seq = event['seq']
                kind = event['kind']
                if kind == 'started':
                    phase = 'running'
                if kind in TERMINAL:
                    phase, result = kind, encode(event)
            db.execute('UPDATE attempt SET phase=?,sequence=?,result=? WHERE lease=?',
                       (phase, seq, result, lease))
            return dict(self.attempt(db, lease))

    def run_request(self, lease):
        with self.db(True) as db:
            row = dict(self.attempt(db, lease))
            node = self.node(db, row['node'])
            return row, node

    def transfers(self):
        with self.db(True) as db:
            return [(row['lease'], json.loads(row['facts']), json.loads(row['receipt']) if row['receipt'] else None)
                    for row in db.execute("""SELECT a.lease,q.facts,q.receipt FROM archive q JOIN attempt a
                       ON a.comparison=q.comparison AND a.number=q.number ORDER BY q.rowid""")]

    def reclaim_reference(self, db, attempt):
        root = self.run_root(db, attempt)
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='comparison_node'").fetchone():
            rows = db.execute("""SELECT c.id AS comparison, NULL AS lease, c.request
                FROM comparison c JOIN comparison_node p ON p.comparison=c.id WHERE c.valid=0 AND p.node=?
                UNION ALL SELECT comparison, lease, request FROM attempt
                WHERE node=? AND verdict IS NULL AND phase IN ('leased','running','unknown','evaluation_needed')""",
                              (attempt['node'], attempt['node']))
        else:
            rows = db.execute('SELECT id AS comparison, NULL AS lease, request FROM comparison WHERE valid=0')
        for row in rows:
            kind = self.references_run(json.loads(row['request']), attempt['lease'], root)
            if kind:
                reference = f"{kind} reference from comparison {row['comparison']}"
                if row['lease']:
                    reference += f" (lease {row['lease']})"
                return reference
        return None

    def reclaim(self, lease, finish=False):
        with self.write() as db:
            self.ensure_comparison_nodes(db, self.meta(db, 'binding'))
            attempt = self.attempt(db, lease)
            if finish:
                if not db.execute('UPDATE reclaim SET finished=1 WHERE lease=?', (lease,)).rowcount:
                    raise StateError('Run was not reserved for reclamation')
                return
            if attempt['phase'] != 'finished' or not attempt['verdict'] or not db.execute(
                    'SELECT 1 FROM archive WHERE comparison=? AND number=? AND receipt IS NOT NULL',
                    (attempt['comparison'], attempt['number'])).fetchone():
                raise StateError('Finished run requires independent settlement and both archive receipts')
            if reference := self.reclaim_reference(db, attempt):
                raise StateError(f'Run files are still referenced: {reference}')
            db.execute('INSERT OR IGNORE INTO reclaim VALUES (?,0)', (lease,))

    def settle(self, lease, session, version, verdict, path):
        if verdict not in ('valid', 'failed', 'invalid'):
            raise StateError('Unknown evidence verdict')
        path = self.evidence(path)
        with self.write() as db:
            attempt = self.attempt(db, lease)
            cmp = self.comparison(db, attempt['comparison'])
            family = self.family(db, cmp['exp'])
            if attempt['verdict']:
                if (attempt['verdict'], attempt['evidence']) == (verdict, path):
                    return dict(attempt)
                raise StateError('Attempt has already been settled')
            if not (family['owner'] == session and family['role'] == 'analysis'
                    and family['version'] == version) and not (
                        family['owner'] is None and family['author'] == session and family['version'] == version
                        and family['handoff'] == path and db.execute(
                            'SELECT 1 FROM session WHERE id=? AND role=? AND exp=?',
                            (session, 'analysis', cmp['exp'])).fetchone()):
                raise StateError('Current independent analysis session must settle this attempt')
            if attempt['phase'] not in TERMINAL or (verdict == 'valid' and attempt['phase'] != 'finished'):
                raise StateError('Run has no matching confirmed terminal evidence')
            if 'plan_ref' in self.meta(db, 'binding'):
                self.save_handoff(db, family, 'analysis', self.attempt_subject(attempt), path)
            db.execute('UPDATE attempt SET verdict=?,evidence=? WHERE lease=?', (verdict, path, lease))
            db.execute('UPDATE comparison SET reserved=0,valid=max(valid,?) WHERE id=?',
                       (int(verdict == 'valid'), cmp['id']))
            if cmp['item'] and verdict == 'valid':
                db.execute("UPDATE item SET outcome='measured',evidence=? WHERE exp=? AND id=?",
                           (path, cmp['exp'], cmp['item']))
            return dict(self.attempt(db, lease))

    def coverage(self, exp, item, session, version, outcome, path):
        if outcome not in ('baseline-covered', 'inapplicable'):
            raise StateError('Coverage requires measured evidence or an evidenced restriction')
        path = self.evidence(path)
        with self.write() as db:
            self.current(self.family(db, exp), session, version, 'analysis')
            changed = db.execute('UPDATE item SET outcome=?,evidence=? WHERE exp=? AND id=? AND outcome IS NULL',
                                 (outcome, path, exp, item)).rowcount
            if not changed:
                raise StateError('Plan item is unauthorized or already covered')

    def archive(self, lease, facts, receipt=None):
        with self.write() as db:
            attempt = self.attempt(db, lease)
            expected = json.loads(attempt['request'])
            node = self.node(db, attempt['node'])
            sha256(facts['id'])
            sha256(facts['sha256'])
            if (facts['instance'] != node['transfer_instance'] or facts['relative'] != expected['relative']
                    or type(facts['size']) is not int or facts['size'] <= 0):
                raise StateError('Transfer package identity does not match the attempt')
            safe_name(facts['name'].removesuffix('.tar'))
            if not facts['name'].endswith('.tar'):
                raise StateError('Expected one sealed tar package')
            existing = db.execute('SELECT * FROM archive WHERE comparison=? AND number=?',
                                  (expected['comparison'], expected['attempt'])).fetchone()
            if existing and existing['facts'] != encode(facts):
                raise StateError('Archive path already has different content')
            if not existing:
                db.execute('INSERT INTO archive(comparison,number,id,facts) VALUES (?,?,?,?)',
                           (expected['comparison'], expected['attempt'], facts['id'], encode(facts)))
            if receipt:
                keys = ('id', 'instance', 'relative', 'size', 'sha256')
                if 'plan_ref' in self.meta(db, 'binding'):
                    keys += ('name', 'drive_relative')
                    if facts.get('drive_relative') != self.directory.name:
                        raise StateError('Expected the batch netdisk directory')
                elif not receipt.get('local_file'):
                    raise StateError('The batch requires a verified local archive')
                if (any(receipt.get(k) != facts.get(k) for k in keys) or
                        not receipt.get('drive_folder') or receipt.get('stage') != 'done'):
                    raise StateError('Verified archive receipt differs from the sealed package')
                if existing and existing['receipt'] and existing['receipt'] != encode(receipt):
                    raise StateError('Previously verified receipt differs')
                db.execute('UPDATE archive SET receipt=? WHERE id=?', (encode(receipt), facts['id']))

    @staticmethod
    def archive_attempts(db):
        return db.execute("""SELECT a.*,c.exp,q.id AS archive_id,q.receipt,r.finished AS reclaim_finished
            FROM attempt a JOIN comparison c ON c.id=a.comparison
            LEFT JOIN archive q ON q.comparison=a.comparison AND q.number=a.number
            LEFT JOIN reclaim r ON r.lease=a.lease ORDER BY a.rowid""")

    def reclaim_status(self, db, attempt):
        if attempt['reclaim_finished'] is not None:
            return ('released' if attempt['reclaim_finished'] else 'release_pending'), None
        if attempt['phase'] != 'finished':
            return None, None
        if not attempt['receipt']:
            return 'awaiting_receipt', None
        if not attempt['verdict']:
            return 'awaiting_settlement', None
        if reference := self.reclaim_reference(db, attempt):
            return 'retained', reference
        return 'ready', None

    def status(self, exp=None):
        with self.db(True) as db:
            db.execute('BEGIN')
            binding = self.meta(db, 'binding')
            migrated = db.execute("SELECT 1 FROM sqlite_master WHERE name='comparison_node'").fetchone()
            families = []
            for row in db.execute('SELECT * FROM family ORDER BY exp'):
                if exp and row['exp'] != exp:
                    continue
                used, reserved = self.budget(db, row['exp'])
                items = [dict(x) for x in db.execute('SELECT * FROM item WHERE exp=? ORDER BY rowid', (row['exp'],))]
                comparisons = [dict(x) for x in db.execute(
                    'SELECT id,item,reference,reserved,valid FROM comparison WHERE exp=? ORDER BY rowid', (row['exp'],))]
                for comparison in comparisons:
                    if migrated:
                        comparison['prepared_nodes'] = [n[0] for n in db.execute(
                            'SELECT node FROM comparison_node WHERE comparison=? ORDER BY node', (comparison['id'],))]
                    else:
                        comparison['prepared_nodes'] = [n['id'] for n in binding['nodes'] if n['enabled']]
                    comparison['reference_nodes'] = [n[0] for n in db.execute(
                        '''SELECT DISTINCT node FROM attempt WHERE comparison=? AND verdict='valid' ORDER BY node''',
                        (comparison['reference'],))]
                    attempt = db.execute('SELECT phase,verdict FROM attempt WHERE comparison=? ORDER BY number DESC',
                                         (comparison['id'],)).fetchone()
                    if attempt and not attempt['verdict']:
                        comparison['next'] = {'leased': 'start', 'running': 'watch', 'unknown': 'reconcile',
                                              'evaluation_needed': 'retry_evaluation', 'finished': 'analysis',
                                              'failed': 'analysis'}[attempt['phase']]
                    elif comparison['valid']:
                        comparison['next'] = 'covered'
                    elif not comparison['reference'] or self.comparison(db, comparison['reference'])['valid']:
                        comparison['next'] = 'claim'
                    else:
                        comparison['next'] = 'waiting_for_reference'
                families.append({**dict(row), 'used': used, 'reserved': reserved, 'items': items,
                                 'comparisons': comparisons})
            attempts = []
            for row in self.archive_attempts(db):
                if exp and row['exp'] != exp:
                    continue
                entry = dict(row)
                spec = json.loads(entry.pop('request'))
                entry.pop('reclaim_finished')
                reclaim_state, reclaim_reason = self.reclaim_status(db, row)
                entry.update(commit=spec['commit'], relative=spec['relative'],
                             result=json.loads(entry['result']) if entry['result'] else None,
                             receipt=json.loads(entry['receipt']) if entry['receipt'] else None,
                             reclaim_state=reclaim_state, reclaim_reason=reclaim_reason)
                attempts.append(entry)
            return {'batch': self.directory.name, 'state': str(self.path), 'closed': self.meta(db, 'closed'),
                    **({'power': self.meta(db, 'power')} if 'plan_ref' in binding else {}),
                    'nodes': binding['nodes'],
                    'blocked': [dict(row) for row in db.execute('SELECT * FROM node_block')],
                    'families': families, 'attempts': attempts}

    def context(self, session=None, exp=None, role=None, lease=None, commit=None):
        with self.db(True) as db:
            if self.meta(db, 'closed'):
                return None
            row = (db.execute('SELECT * FROM session WHERE id=?', (session,)).fetchone()
                   if session else {'role': role, 'exp': exp})
            if not row:
                return None
            if row['role'] == 'root' or row['role'] == 'archive' and not lease:
                return dict(row)
            explicit = self.attempt(db, lease) if lease else None
            selected_exp = row['exp']
            if explicit:
                actual_exp = self.comparison(db, explicit['comparison'])['exp']
                if selected_exp and selected_exp != actual_exp:
                    raise StateError('Context lease belongs to a different family')
                selected_exp = actual_exp
            family = dict(self.family(db, selected_exp))
            attempt = explicit or db.execute("""SELECT a.lease,a.phase,a.request FROM attempt a
                    JOIN comparison c ON c.id=a.comparison WHERE c.exp=? ORDER BY a.rowid DESC LIMIT 1""",
                                 (selected_exp,)).fetchone()
            extra = {}
            if 'plan_ref' in self.meta(db, 'binding'):
                handoffs = {}
                for record in db.execute('SELECT stage,subject,path FROM stage_handoff WHERE exp=? ORDER BY rowid',
                                         (selected_exp,)):
                    stage = record['stage']
                    if stage in ('start', 'finished', 'analysis', 'archive') and attempt and (
                            record['subject'] != self.attempt_subject(attempt) and record['subject'] != 'family'):
                        continue
                    if stage in ('implementation', 'review', 'approved') and commit and record['subject'] != commit:
                        continue
                    handoffs[record['stage']] = {'subject': record['subject'], 'path': record['path']}
                used, reserved = self.budget(db, selected_exp)
                extra = {'handoffs': handoffs, 'used': used, 'reserved': reserved,
                         'plan_section': self.meta(db, 'plan_sections')[selected_exp],
                         'pending': sorted(self.pending_items(db, selected_exp))}
            return {**dict(row), **family, **extra, 'role': row['role'], 'current': not session or family['owner'] == session,
                    'latest_attempt': {key: attempt[key] for key in ('lease', 'phase')} if attempt else None}
    def begin_power(self, target):
        with self.write() as db:
            if 'plan_ref' not in self.meta(db, 'binding'):
                raise StateError('Power automation is available only for new batches')
            power = self.meta(db, 'power')
            if power['target'] == target:
                return power
            if target == 'cpu' and power['target'] is None:
                if (db.execute("SELECT 1 FROM item WHERE outcome IS NULL").fetchone() or
                        db.execute("SELECT 1 FROM attempt WHERE verdict IS NULL OR phase IN "
                                   "('leased','running','unknown')").fetchone() or
                        db.execute("SELECT 1 FROM node_block").fetchone()):
                    raise StateError('Both hosts must finish and settle GPU work before the switch')
            elif (target == 'off' and power['target'] == 'cpu' and len(power['nodes']) == 2 and
                  set(power['nodes'].values()) == {'cpu'}):
                self.check_close(db)
            else:
                raise StateError('Power request does not follow the batch lifecycle')
            power = {'target': target, 'nodes': {}, 'runtime_checked': False}
            db.execute("UPDATE meta SET value=? WHERE key='power'", (encode(power),))
            return power

    def confirm_power_runtime(self):
        with self.write() as db:
            power = self.meta(db, 'power')
            if power['target'] != 'cpu':
                raise StateError('GPU drain is not active')
            power['runtime_checked'] = True
            db.execute("UPDATE meta SET value=? WHERE key='power'", (encode(power),))
            return power

    def record_power(self, node, target, stage):
        with self.write() as db:
            self.node(db, node)
            power = self.meta(db, 'power')
            if power['target'] != target:
                raise StateError('Power target changed')
            if stage != 'stopped' or power['nodes'].get(node) != 'cpu':
                power['nodes'][node] = stage
                db.execute("UPDATE meta SET value=? WHERE key='power'", (encode(power),))
            return power

    def check_close(self, db):
        self.ensure_comparison_nodes(db, self.meta(db, 'binding'))
        pending = db.execute('SELECT count(*) FROM item WHERE outcome IS NULL').fetchone()[0]
        unsettled = db.execute('SELECT count(*) FROM attempt WHERE verdict IS NULL').fetchone()[0]
        unarchived = db.execute("""SELECT count(*) FROM attempt a LEFT JOIN archive q
            ON q.comparison=a.comparison AND q.number=a.number WHERE
            (a.phase='finished' OR q.id IS NOT NULL) AND q.receipt IS NULL
            """).fetchone()[0]
        blocks = db.execute('SELECT count(*) FROM node_block').fetchone()[0]
        releasing = sum(self.reclaim_status(db, row)[0] in ('ready', 'release_pending')
                        for row in self.archive_attempts(db))
        if pending or unsettled or unarchived or blocks or releasing:
            raise StateError(f'Pending items={pending}, attempts={unsettled}, archives={unarchived}, '
                             f'node blocks={blocks}, reclamations={releasing}')

    def close(self):
        with self.write() as db:
            binding = self.meta(db, 'binding')
            self.ensure_comparison_nodes(db, binding)
            self.check_close(db)
            if 'plan_ref' in binding:
                power = self.meta(db, 'power')
                if power['target'] != 'off' or power['nodes'] != {node['id']: 'off' for node in binding['nodes']}:
                    raise StateError('Confirm both AutoDL instances are shut down before closing')
            db.execute("UPDATE meta SET value='true' WHERE key='closed'")
