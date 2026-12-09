"""Validate batch reading material and render the same references for agents and readers."""

import os
from pathlib import PurePosixPath
import re
from urllib.parse import quote, unquote


FAMILY_ROLES = ('code', 'review', 'execute', 'analysis')
BATCH_ROLES = ('root', 'archive')
ROLES = (*BATCH_ROLES, *FAMILY_ROLES)
STAGES = ('dispatch', 'next', 'resume', 'explore')
ROLE_LABEL = {'root': '主调度', 'code': '编码', 'review': '审查', 'execute': '执行',
              'analysis': '独立分析', 'archive': '归档'}
STAGE_LABEL = {'dispatch': '首次派发', 'next': '续跑', 'resume': 'compact 或断线恢复', 'explore': '探索'}


def relative_path(value, location):
    if (not isinstance(value, str) or not value or re.search(r'[\x00-\x1f:\\]', value)
            or not PurePosixPath(value).parts or PurePosixPath(value).is_absolute()
            or '..' in PurePosixPath(value).parts):
        raise ValueError(f'{location}: expected a relative path inside its source directory')
    return PurePosixPath(value)


def headings(text):
    """Yield headings outside fenced examples, including their Markdown fragment IDs."""
    fence = None
    used = set()
    for number, line in enumerate(text.splitlines()):
        delimiter = re.match(r'^ {0,3}(' + chr(96) + r'{3,}|~{3,})(.*)$', line)
        if delimiter:
            token, rest = delimiter.groups()
            if fence is None:
                fence = token
            elif token.startswith(fence) and not rest.strip():
                fence = None
            continue
        if fence is not None:
            continue
        match = re.match(r'^ {0,3}(#{1,6})[ \t]+(.+?)\s*#*\s*$', line)
        if not match:
            continue
        level, title = match.groups()
        plain = re.sub(r'\[([^]]+)\]\([^)]+\)|<[^>]+>', r'\1', title)
        fragment = re.sub(r'[^\w -]', '', plain.lower()).replace(' ', '-')
        anchor, occurrence = fragment, 1
        while anchor in used:
            anchor = f'{fragment}-{occurrence}'
            occurrence += 1
        used.add(anchor)
        yield number, len(level), title, anchor


def absolute_target(document):
    def replace(match):
        raw, separator, fragment = match[2].partition('#')
        path = (document.parent / unquote(raw)).resolve().as_posix()
        fragment = separator + quote(unquote(fragment)) if separator else ''
        return f'{match[1]}{quote(path, safe="/:")}{fragment}{match[3]}'
    return replace


def markdown_section(path, title):
    text = path.read_text(encoding='utf-8-sig')
    sections = list(headings(text))
    for index, (start, level, heading, _) in enumerate(sections):
        if heading == title:
            stop = next((line for line, depth, *_ in sections[index + 1:] if depth <= level), None)
            body = '\n'.join(text.splitlines()[start + 1:stop]).strip()
            return re.sub(r'(\]\()(\.{1,2}/[^)\s]+)(\))', absolute_target(path), body)
    raise ValueError(f'Missing required framework section {title!r} in {path}')


def document(root, locator, location, *, check_heading=True):
    if not isinstance(locator, str):
        raise ValueError(f'{location}: expected a Markdown path with an optional #section')
    raw, separator, fragment = locator.partition('#')
    path = (root / relative_path(raw, location)).resolve()
    if root not in path.parents or path.suffix != '.md' or not path.is_file():
        raise ValueError(f'{location}: Markdown file {raw!r} is missing or outside the plan directory')
    if separator and check_heading:
        anchor = unquote(fragment)
        if not anchor or not any(anchor == value or anchor == title for _, _, title, value in
                                 headings(path.read_text(encoding='utf-8-sig'))):
            raise ValueError(f'{location}: section {fragment!r} does not exist in {raw}')
    return path


def validate_reading(root, mapping, roles, location, require_all):
    if not isinstance(mapping, dict) or set(mapping) - set(roles):
        raise ValueError(f'{location}: expected reading lists for {", ".join(roles)}')
    for role in roles:
        field = f'{location}.{role}'
        lists = mapping.get(role, {})
        stages = STAGES if role in FAMILY_ROLES else STAGES[:-1]
        if not isinstance(lists, dict) or set(lists) - {'always', *stages}:
            raise ValueError(f'{field}: expected always and optional stages {", ".join(stages)}')
        if require_all and not lists.get('always'):
            raise ValueError(f'{field}.always: at least one required reading item is needed')
        for stage, items in lists.items():
            if not isinstance(items, list):
                raise ValueError(f'{field}.{stage}: expected a list of reading items')
            for number, item in enumerate(items, 1):
                entry = f'{field}.{stage}[{number}]'
                if not isinstance(item, dict) or ('scope' in item and
                                                 (not isinstance(item['scope'], str) or not item['scope'].strip())):
                    raise ValueError(f'{entry}: expected a reading entry with an optional nonempty scope')
                kind = item.keys() - {'scope'}
                if kind == {'doc'}:
                    document(root, item['doc'], entry)
                elif kind == {'source', 'symbol'}:
                    relative_path(item['source'], entry)
                    if not isinstance(item['symbol'], str) or not item['symbol'].strip():
                        raise ValueError(f'{entry}: source symbol must be specified')
                else:
                    raise ValueError(f'{entry}: specify doc, or source and symbol')


def validate_context_stage(role, stage):
    if stage not in STAGES or (stage == 'explore' and role in BATCH_ROLES):
        raise ValueError(f'Invalid context stage {stage!r} for {role}')


def reading_for(matrix, role, stage, family=None):
    group = family if role in FAMILY_ROLES else matrix
    lists = (group or {}).get('reading', {}).get(role, {})
    return [*lists.get('always', ()), *lists.get(stage, ())]


def document_link(root, locator, relative_to=None):
    raw, _, section = locator.partition('#')
    path = (root / raw).resolve()
    target = path.as_posix()
    if relative_to is not None:
        try:
            target = os.path.relpath(path, relative_to).replace(os.sep, '/')
        except ValueError:  # Different Windows volumes.
            pass
    if section:
        anchor = unquote(section)
        if path.is_file():
            anchor = next((value for _, _, title, value in headings(path.read_text(encoding='utf-8-sig'))
                           if anchor in (title, value)), anchor)
        fragment = '#' + quote(anchor)
    else:
        fragment = ''
    label = f'{raw} § {unquote(section)}' if section else raw
    return f'[{label}]({quote(target, safe="/:")}{fragment})'


def reading_line(root, item, commit, relative_to=None):
    if 'doc' in item:
        reference = document_link(root, item['doc'], relative_to)
    else:
        reference = f"commit {commit} 的 {item['source']}，符号 {item['symbol']}"
    return reference + (f" · {item['scope']}" if item.get('scope') else '')


def render_index(directory, binding, matrix):
    root = (directory / binding['plan_ref']).resolve().parent
    lines = ['<!-- Generated by Harness render-index from matrix.json -->',
             f"# {binding['batch']} 批次阅读索引", '',
             f"方案 SHA-256　{binding['plan_sha256']}", f"源码基线　{binding['baseline']}", '',
             '## 授权矩阵', '',
             '| 族 | 授权项 | 额度 | 依赖 | 方案 |',
             '|---|---|---:|---|---|']
    for family in matrix['families']:
        items = '、'.join(family['items']) or '待指令'
        dependencies = '、'.join(family.get('depends_on', ())) or '无'
        plan = document_link(root, family['plan'], directory)
        lines.append(f"| {family['id']} | {items} | {family['allowance']} | {dependencies} | {plan} |")
    for title, group, roles in [('批次共同材料', matrix, BATCH_ROLES), *(
            (family['id'], family, FAMILY_ROLES) for family in matrix['families'] if family['items'])]:
        lines.extend(['', f'## {title}', ''])
        if not group.get('reading'):
            lines.append('主调度与归档按框架角色指南的必读清单执行。')
        for role in roles:
            stages = group.get('reading', {}).get(role, {})
            if not stages:
                continue
            lines.extend([f'### {ROLE_LABEL[role]}', ''])
            for stage, label in [('always', '每次必读'), *STAGE_LABEL.items()]:
                for item in stages.get(stage, ()):
                    lines.append(f"- {label} · {reading_line(root, item, binding['baseline'], directory)}")
            lines.append('')
    return '\n'.join(lines).rstrip() + '\n'
