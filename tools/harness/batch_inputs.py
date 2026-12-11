"""Frozen input validation for new harness batches."""

import hashlib
import json
from pathlib import Path, PurePosixPath
import re

from reading import BATCH_ROLES, FAMILY_ROLES, document, validate_reading


MAX_NODES = 10


def node_inputs(nodes):
    if not isinstance(nodes, list) or not 1 <= len(nodes) <= MAX_NODES:
        raise ValueError(f'Bind 1–{MAX_NODES} single-GPU hosts')
    for key in ('id', 'route', 'console_instance', 'transfer_instance'):
        if len({n[key] for n in nodes if isinstance(n.get(key), str) and n[key]}) != len(nodes):
            raise ValueError(f'Hosts need distinct {key} values')
    for node in nodes:
        if node.get('enabled') is not True or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', node['id']):
            raise ValueError('Supply an enabled node and a valid SSH host alias')
        for key in ('repository', 'root', 'runner', 'python', 'outbox', 'transfer_state'):
            if not PurePosixPath(node[key]).is_absolute():
                raise ValueError(f'{node["id"]}.{key} must be an absolute Linux path')
        if not re.fullmatch('[a-f0-9]{64}', node['runner_sha256']):
            raise ValueError(f'{node["id"]}: set runner_sha256')
        for key in ('expected_bytes', 'package_bytes', 'reserve_bytes'):
            if type(node[key]) is not int or node[key] <= 0:
                raise ValueError(f'{node["id"]}.{key} must be positive bytes')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def plan_digest(entry):
    if not entry.is_file():
        raise ValueError(f'Scientific plan not found: {entry}')
    contents = hashlib.sha256()
    for path in sorted(entry.parent.rglob('*.md')):
        contents.update(path.relative_to(entry.parent).as_posix().encode() + b'\0')
        contents.update(bytes.fromhex(digest(path)))
    return contents.hexdigest()


def has_reading(matrix):
    return 'reading' in matrix or any('reading' in family for family in matrix['families'])


def validate_group(binding):
    group = binding['group']
    members = group['batches']
    conditional = binding.get('conditional_family')
    if (len(members) != 3 or len(set(members)) != 3 or
            (binding['batch'] in members) == (conditional is not None) or
            (conditional is not None and conditional not in ('E21', 'EXP35', 'EXP36')) or
            any(not re.fullmatch(r'\d{8}-\d{6}', member) for member in members) or
            group['reference_node'] not in {node['id'] for node in binding['nodes']} or
            not all(node.get('shared_gpu_lock') is True for node in binding['nodes']) or
            any(not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', group[key])
                for key in ('reference', 'reference_family'))):
        raise ValueError('Invalid three-batch group or B0 identity')


def input_path(directory, value):
    path = (directory / value).resolve()
    imported = directory.parent.parent
    manifest = imported / 'manifest.json'
    if imported.name == 'legacy' and directory.parent.name == 'experiments' and manifest.is_file():
        index = json.loads(manifest.read_text(encoding='utf-8'))
        original = (Path(index['source']) / directory.name / value).resolve()
        copy = index['references'].get(str(original))
        if copy:
            return (imported.parent / copy).resolve()
    return path


def inputs(directory, binding, *, require_reading=False):
    def path(key):
        return input_path(directory, binding[key])

    def require(condition, message):
        if not condition:
            raise ValueError(message)

    plan = path('plan_ref')
    require(plan_digest(plan) == binding['plan_sha256'], 'Scientific plan version differs from plan_sha256')
    config_path, matrix_path = path('config'), path('matrix')
    config = json.loads(config_path.read_text(encoding='utf-8-sig'))
    matrix = json.loads(matrix_path.read_text(encoding='utf-8-sig'))
    if 'science_plan_ref' in binding:
        require(plan_digest(path('science_plan_ref')) == binding['science_plan_sha256'],
                'Scientific source version differs from science_plan_sha256')
    if 'matrix_sha256' in binding:
        require(digest(matrix_path) == binding['matrix_sha256'], 'Execution matrix differs from matrix_sha256')
    indexed = require_reading or has_reading(matrix)
    if indexed:
        root = plan.parent
        archived_plans = directory.parent.parent / 'references'
        require(('plans' in (part.casefold() for part in root.parts) or root.is_relative_to(archived_plans))
                and root != directory and root not in directory.parents and directory not in root.parents,
                'plan_ref must point into a separate external plans directory')
        require(plan.suffix == '.md', 'plan_ref must be a Markdown file')
        validate_reading(root, matrix.get('reading', {}), BATCH_ROLES, 'matrix.reading', False)
    require(re.fullmatch('[a-f0-9]{40}', binding['baseline']), 'Set baseline to the full Git SHA')
    require(re.fullmatch(r'[\w-]+', binding['scene']), 'Invalid scene slug')
    for key in ('poses_sha256', 'point_cloud_sha256'):
        require(re.fullmatch('[a-f0-9]{64}', binding['input'][key]), f'Invalid input.{key}')
    require(config['seed'] == binding['seed'] and config['data']['root'] == binding['scene_root']
            and config['eval'] == binding['evaluation'], 'config.json and binding.json disagree on input or evaluation')
    node_inputs(binding['nodes'])
    require(binding.get('quark_root') and binding.get('source_remote'), 'Set quark_root and source_remote')
    rows = []
    known = set()
    for family in matrix['families']:
        exp, folder, items, allowance = (family[k] for k in ('id', 'folder', 'items', 'allowance'))
        require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', exp) and exp not in known
                and re.fullmatch(r'[\w-]+', folder), f'Invalid family ID or folder: {exp}')
        require(isinstance(items, list) and all(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', i) for i in items)
                and len(set(items)) == len(items) and type(allowance) is int
                and (allowance >= len(items) if items else allowance == 0), f'Invalid items or allowance: {exp}')
        if indexed:
            location = f'matrix.families[{exp}]'
            card = document(plan.parent, family['plan'], f'{location}.plan')
            validate_reading(plan.parent, family.get('reading', {}), FAMILY_ROLES,
                             f'{location}.reading', bool(items))
        else:
            card = (plan.parent / family['plan'].split('#', 1)[0]).resolve()
            require(card.is_relative_to(plan.parent) and card.is_file(), f'Missing scientific plan section: {exp}')
        known.add(exp)
        rows.append(((exp, folder, str(card), allowance), items))
    dependencies = {family['id']: set(family.get('depends_on', [])) for family in matrix['families']}
    if 'group' in binding:
        validate_group(binding)
        known_items = {item for _, items in rows for item in items}
        for item, requirements in binding.get('item_requirements', {}).items():
            require(item in known_items and isinstance(requirements, list) and requirements and
                    all(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', name) for name in requirements),
                    f'Invalid shared evidence requirements for {item}')
    require(len({row[0][1] for row in rows}) == len(rows) and any(items for _, items in rows),
            'Use unique family folders and authorize at least one item')
    if conditional := binding.get('conditional_family'):
        require('group' in binding and [family[0] for family, _ in rows] == [conditional],
                'A conditional batch must bind only its authorized family to the original group')
    authorized = {row[0][0] for row in rows if row[1]}
    resolved = set()
    while remaining := authorized - resolved:
        ready = {exp for exp in remaining if dependencies[exp] <= resolved}
        require(ready, 'Family dependencies contain a cycle or an unauthorized or unknown family')
        resolved.update(ready)
    return config, matrix, rows, digest(config_path), digest(matrix_path)
