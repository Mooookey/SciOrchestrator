"""The catalog, review and execution handoff for controller-owned comparisons."""

import hashlib
import json
import re

from scheduler import (Scheduler, ScheduleError, batch_plan, bind_inputs, catalog_entries, catalog_inputs,
                       check_host, encode, fixed_node, integer, name, one, token_name, unique_list)


def reference(value):
    if not isinstance(value, str) or not value.strip():
        raise ScheduleError('Supply an evidence or authorization reference')
    return value


def derived_entry(db, batch, comparison):
    row = db.execute('SELECT entry FROM catalog_derived WHERE batch=? AND comparison=?', (batch, comparison)).fetchone()
    return json.loads(row[0]) if row else None


def family_of(db, batch, comparison):
    catalog = batch_plan(db, batch).get('catalog', {})
    entry = next((e for e in catalog.get('entries', []) if e['id'] == comparison), None)
    entry = entry or derived_entry(db, batch, comparison)
    return entry['family'] if entry else None


def bind_analysis(db, session, family):
    old = db.execute('SELECT family FROM session_family WHERE session=?', (session,)).fetchone()
    if old and old['family'] != family:
        raise ScheduleError('Use a separate analysis session for another family')
    db.execute('INSERT OR IGNORE INTO session_family VALUES (?,?)', (session, family))


def require_catalog(db, batch):
    Scheduler.batch_open(db, batch)
    catalog = batch_plan(db, batch).get('catalog')
    if catalog is None:
        raise ScheduleError('Automatic dispatch requires a batch catalog')
    return catalog


def approve(scheduler, batch, family, commit, reviewer, evidence):
    if not isinstance(commit, str) or not re.fullmatch(r'[a-f0-9]{40}|[a-f0-9]{64}', commit):
        raise ScheduleError('Supply the full reviewed Git commit')
    name(reviewer)
    reference(evidence)
    with scheduler.transaction(batch) as db:
        catalog = require_catalog(db, batch)
        if not any(item['id'] == family for item in catalog['families']):
            raise ScheduleError('Unknown catalog family')
        key = (batch, family, commit)
        old = db.execute('SELECT reviewer,evidence FROM dispatch_approval WHERE batch=? AND family=? AND commit_sha=?',
                         key).fetchone()
        if old and tuple(old) != (reviewer, evidence):
            raise ScheduleError('There is already a different review record for this commit')
        db.execute('INSERT OR IGNORE INTO dispatch_approval VALUES (?,?,?,?,?)', (*key, reviewer, evidence))
    return {'batch': batch, 'family': family, 'commit': commit, 'reviewer': reviewer, 'evidence': evidence}


def check_capacity(db, batch, catalog, comparison, new_entry=None):
    entry = new_entry or derived_entry(db, batch, comparison)
    if not entry:
        return
    family = next(item for item in catalog['families'] if item['id'] == entry['family'])
    explorations = {r['comparison'] for r in db.execute(
        "SELECT comparison FROM catalog_derived WHERE batch=? AND json_extract(entry,'$.family')=?",
        (batch, family['id']))}
    committed = {r[0] for r in db.execute('''SELECT comparison FROM ledger.attempt
        WHERE verdict='valid' OR (verdict IS NULL AND phase<>'cancelled')
        UNION SELECT comparison FROM dispatch_job WHERE batch=? AND lease IS NULL''', (batch,))}
    if len(family['items']) + len((explorations & committed) | {comparison}) > family['allowance']:
        raise ScheduleError('Family allowance is reserved for existing runs and original plan items')


def register_derived(scheduler, batch, identifier, family, prior_lease, authorization, requires):
    name(identifier)
    name(family)
    reference(authorization)
    unique_list(requires, 'required evidence', token_name)
    with scheduler.transaction(batch) as db:
        catalog = require_catalog(db, batch)
        if any(item['id'] == identifier for item in catalog['entries']):
            raise ScheduleError('Comparison already belongs to the original catalog')
        prior = one(db, 'SELECT comparison,phase,verdict,evidence FROM ledger.attempt WHERE lease=?',
                    (name(prior_lease),), 'prior lease')
        if prior['phase'] not in ('finished', 'failed') or not prior['verdict'] or not prior['evidence'] or (
                family_of(db, batch, prior['comparison']) != family):
            raise ScheduleError('A derived comparison requires a settled result in the same family')
        entry = {'id': identifier, 'family': family, 'kind': 'derived', 'state': 'ready', 'requires': requires,
                 'prior_lease': prior_lease, 'analysis': prior['evidence'], 'authorization': authorization}
        old = derived_entry(db, batch, identifier)
        if old:
            if old != entry:
                raise ScheduleError('Derived comparison registration is frozen')
            return entry
        check_capacity(db, batch, catalog, identifier, entry)
        db.execute('INSERT INTO catalog_derived VALUES (?,?,?)', (batch, identifier, encode(entry)))
        return entry


def approval_for(db, batch, identifier, job, isolation, timing_token, candidates):
    catalog = require_catalog(db, batch)
    sources = catalog_inputs(db, batch)
    entry = next((e for e in catalog_entries(db, batch, catalog, sources) if e['id'] == identifier), None)
    if entry is None:
        raise ScheduleError('Comparison is not authorized in the catalog')
    pinned = fixed_node(db, batch, identifier)
    if bind_inputs(job, entry, sources, pinned) != job:
        raise ScheduleError('Prepared recipe no longer matches published evidence')
    if timing_token is not None and (isolation != 'exclusive' or timing_token not in entry['requires'] or
            not pinned or not any(s['token'] == timing_token and s.get('node') == pinned for s in sources)):
        raise ScheduleError('Timed pairing requires exclusive isolation and published evidence on the prepared node')
    plan = batch_plan(db, batch)
    compatible = []
    for host in candidates:
        try:
            check_host(plan, host, job, pinned)
        except ScheduleError:
            continue
        compatible.append(host)
    if not compatible:
        raise ScheduleError('No candidate matches the prepared node and input bindings')
    review = one(db, 'SELECT reviewer,evidence FROM dispatch_approval WHERE batch=? AND family=? AND commit_sha=?',
                 (batch, entry['family'], job.get('commit')), 'approval for the prepared commit')
    return entry['family'], dict(review)


def route_choices(node, candidates):
    if node is not None and candidates is None:
        return [name(node)]
    if node is None and candidates:
        return unique_list(candidates, 'ordered candidate hosts', name)
    raise ScheduleError('Specify a node or an ordered list of candidate hosts')


def owner(db, identifier):
    row = db.execute("SELECT session,version FROM ledger.assignment WHERE role='execute' AND subject=?",
                     (identifier,)).fetchone()
    return dict(row) if row else None


def enqueue(scheduler, batch, items):
    if not isinstance(items, list) or not items:
        raise ScheduleError('Supply an ordered list of comparisons')
    queued = []
    identifiers = unique_list([item['identifier'] for item in items], 'comparisons', name)
    with scheduler.transaction(batch) as db:
        catalog = require_catalog(db, batch)
        for identifier, item in zip(identifiers, items):
            candidates = route_choices(item.get('node'), item.get('candidates'))
            peak = integer(item['peak_mib'], 'peak_mib')
            isolation = item['isolation']
            timing_token = item.get('timing_token')
            if isolation not in ('shared', 'exclusive') or (item.get('timed') and isolation != 'exclusive'):
                raise ScheduleError('Declare shared or exclusive isolation. Timed runs require exclusive isolation')
            session = name(item['session'])
            for host in candidates:
                one(db, 'SELECT 1 FROM node WHERE id=?', (host,), 'candidate node')
            job = one(db, 'SELECT recipe FROM ledger.comparison WHERE id=?', (identifier,), 'prepared comparison')[0]
            family, review = approval_for(db, batch, identifier, json.loads(job), isolation, timing_token, candidates)
            request = {'family': family, 'candidates': candidates, 'peak_mib': peak, 'isolation': isolation,
                       'timed': bool(item.get('timed') or timing_token), 'timing_token': timing_token,
                       'digest': hashlib.sha256(job.encode()).hexdigest(), 'review': review, 'submitted_by': session}
            old = db.execute('SELECT id,spec,lease FROM dispatch_job WHERE batch=? AND comparison=?',
                             (batch, identifier)).fetchone()
            if old:
                frozen = json.loads(old['spec'])
                if any(frozen[key] != value for key, value in request.items()):
                    raise ScheduleError('Comparison is already queued with another dispatch request')
                queued.append({'id': old['id'], 'comparison': identifier, 'lease': old['lease']})
                continue
            if db.execute('SELECT 1 FROM ledger.attempt WHERE comparison=?', (identifier,)).fetchone():
                raise ScheduleError('Comparison already ran. A retry needs an explicit execution decision')
            check_capacity(db, batch, catalog, identifier)
            previous = owner(db, identifier)
            participants = sorted({session, previous['session']} if previous else {session})
            cursor = db.execute('INSERT INTO dispatch_job(batch,comparison,spec) VALUES (?,?,?)',
                                (batch, identifier, encode({**request, 'owner': previous, 'participants': participants})))
            queued.append({'id': cursor.lastrowid, 'comparison': identifier, 'lease': None})
    return queued


def drop(scheduler, batch, identifier):
    with scheduler.transaction(batch) as db:
        deleted = db.execute('DELETE FROM dispatch_job WHERE batch=? AND comparison=? AND lease IS NULL',
                             (batch, name(identifier))).rowcount
    return {'comparison': identifier, 'dropped': bool(deleted)}


def admit_dispatch(db, batch, row, dispatch_id, queue, job, observations, peak):
    if not row or row['id'] != dispatch_id or row['lease'] is not None:
        raise ScheduleError('Dispatch item is no longer pending')
    spec = json.loads(row['spec'])
    if spec['peak_mib'] != peak or spec['candidates'] != [facts['node'] for facts in observations]:
        raise ScheduleError('Dispatch observations do not match the queued request')
    if queue['mode'] != spec['isolation']:
        raise ScheduleError(f"Queue must provide {spec['isolation']} isolation")
    if spec['digest'] != hashlib.sha256(encode(job).encode()).hexdigest() or spec['owner'] != owner(
            db, row['comparison']):
        raise ScheduleError('Prepared recipe or execution assignment changed. Review and requeue the item')
    family, review = approval_for(db, batch, row['comparison'], job, spec['isolation'], spec['timing_token'],
                                  spec['candidates'])
    if (family, review) != (spec['family'], spec['review']):
        raise ScheduleError('Approval or family changed')
    return spec


def identity(lease):
    return 'dispatch-controller-' + lease


def record_dispatch(db, row, lease):
    subject = row['comparison']
    session = identity(lease)
    old = owner(db, subject)
    version = old['version'] + 1 if old else 1
    db.execute("DELETE FROM ledger.session_focus WHERE role='execute' AND subject=?", (subject,))
    db.execute('''INSERT INTO ledger.assignment VALUES ('execute',?,?,?) ON CONFLICT(role,subject)
                  DO UPDATE SET session=excluded.session,version=excluded.version''', (subject, session, version))
    db.execute("INSERT INTO ledger.session_focus VALUES (?,'execute',?)", (session, subject))
    db.execute('INSERT INTO session_batch VALUES (?,?)', (session, row['batch']))
    db.execute('UPDATE dispatch_job SET lease=?,blocked=NULL WHERE id=?', (lease, row['id']))
    return session
