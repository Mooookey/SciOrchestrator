"""Frozen input validation for new harness batches."""

import hashlib
import json
from pathlib import Path, PurePosixPath
import re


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


def inputs(directory, binding):
    def path(key):
        value = Path(binding[key])
        return (directory / value).resolve()

    def require(condition, message):
        if not condition:
            raise ValueError(message)

    plan = path('plan_ref')
    require(plan_digest(plan) == binding['plan_sha256'], 'Scientific plan version differs from plan_sha256')
    config_path, matrix_path = path('config'), path('matrix')
    config = json.loads(config_path.read_text(encoding='utf-8-sig'))
    matrix = json.loads(matrix_path.read_text(encoding='utf-8-sig'))
    require(re.fullmatch('[a-f0-9]{40}', binding['baseline']), 'Set baseline to the full Git SHA')
    require(re.fullmatch(r'[\w-]+', binding['scene']), 'Invalid scene slug')
    for key in ('poses_sha256', 'point_cloud_sha256'):
        require(re.fullmatch('[a-f0-9]{64}', binding['input'][key]), f'Invalid input.{key}')
    require(config['seed'] == binding['seed'] and config['data']['root'] == binding['scene_root']
            and config['eval'] == binding['evaluation'], 'config.json and binding.json disagree on input or evaluation')
    nodes = binding['nodes']
    require(len(nodes) == 2 and all(n['enabled'] is True for n in nodes), 'Bind the two single-GPU hosts')
    for key in ('id', 'route', 'console_instance', 'transfer_instance'):
        require(len({n[key] for n in nodes if n[key] and isinstance(n[key], str)}) == 2,
                f'Both hosts need distinct {key} values')
    require(binding.get('quark_root') and binding.get('source_remote'), 'Set quark_root and source_remote')
    for node in nodes:
        require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]+', node['id']), 'Invalid SSH host alias')
        for key in ('repository', 'root', 'runner', 'python', 'outbox', 'transfer_state'):
            require(PurePosixPath(node[key]).is_absolute(), f'{node["id"]}.{key} must be an absolute Linux path')
        require(re.fullmatch('[a-f0-9]{64}', node['runner_sha256']), f'{node["id"]}: set runner_sha256')
        for key in ('expected_bytes', 'package_bytes', 'reserve_bytes'):
            require(type(node[key]) is int and node[key] > 0, f'{node["id"]}.{key} must be positive bytes')
    rows = []
    known = set()
    for family in matrix['families']:
        exp, folder, items, allowance = (family[k] for k in ('id', 'folder', 'items', 'allowance'))
        require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', exp) and exp not in known
                and re.fullmatch(r'[\w-]+', folder), f'Invalid family ID or folder: {exp}')
        require(isinstance(items, list) and all(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', i) for i in items)
                and len(set(items)) == len(items) and type(allowance) is int
                and (allowance >= len(items) if items else allowance == 0), f'Invalid items or allowance: {exp}')
        card = (plan.parent / family['plan'].split('#', 1)[0]).resolve()
        require(card.is_relative_to(plan.parent) and card.is_file(), f'Missing scientific plan section: {exp}')
        known.add(exp)
        rows.append(((exp, folder, str(card), allowance), items))
    dependencies = {family['id']: set(family.get('depends_on', [])) for family in matrix['families']}
    require(len({row[0][1] for row in rows}) == len(rows) and any(items for _, items in rows),
            'Use unique family folders and authorize at least one item')
    authorized = {row[0][0] for row in rows if row[1]}
    resolved = set()
    while remaining := authorized - resolved:
        ready = {exp for exp in remaining if dependencies[exp] <= resolved}
        require(ready, 'Family dependencies contain a cycle or an unauthorized or unknown family')
        resolved.update(ready)
    return config, matrix, rows, digest(config_path), digest(matrix_path)
