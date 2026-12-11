"""Render dispatch context using the current framework guides and frozen batch references."""

from pathlib import Path
from urllib.parse import quote

from batch_inputs import input_path, plan_digest
from reading import ROLE_LABEL, STAGE_LABEL, markdown_section, reading_line
from state import StateError


GUIDES = {'root': '调度.md', 'code': '编码.md', 'review': '审查.md', 'execute': '执行.md',
          'analysis': '分析.md', 'archive': '归档.md'}
HANDOFFS = {'implementation': '实现', 'review': '审查', 'approved': '批准', 'start': '开跑',
            'finished': '终态', 'analysis': '独立分析', 'archive': '归档'}
ROLE_HANDOFFS = {
    'root': tuple(HANDOFFS), 'code': ('implementation', 'review', 'approved'),
    'review': ('implementation', 'review', 'approved'),
    'execute': ('implementation', 'approved', 'start', 'finished', 'analysis'),
    'analysis': ('implementation', 'approved', 'start', 'finished', 'analysis'),
    'archive': ('finished', 'analysis', 'archive'),
}


def file_link(path):
    path = Path(path)
    return f'[{path.name}]({quote(path.as_posix(), safe="/:")})'


def evidence_lines(directory, label, attempt):
    lines = [f"{label} lease {attempt['lease']} · {attempt['node']} · {attempt['request']['commit']}",
             f"{label}目录　{attempt['root']}"]
    if attempt['evidence']:
        lines.append(f"{label}结论　{file_link(directory / attempt['evidence'])}")
    analysis = attempt.get('handoffs', {}).get('analysis')
    if analysis and analysis['path'] != attempt['evidence']:
        lines.append(f"{label}独立分析交接　{file_link(directory / analysis['path'])}")
    for key in ('summary', 'evaluation', 'benchmark'):
        if key in attempt['result']:
            lines.append(f"{label} {key}　{attempt['result'][key]}")
    return lines


def next_action(focus):
    role, stage, attempt = (focus[key] for key in ('role', 'stage', 'attempt'))
    if not focus['current']:
        return '此会话的写入权已转交，请把当前状态和证据位置交回主调度。'
    if role == 'root':
        return '先查询 status 和双节点 probe，再按已授权、已就绪的工作派发。'
    envelope = '取得或复核当前会话登记和写入权后，'
    if role == 'archive':
        if not attempt:
            return '查 status，选定一条已完成记录，再以原 lease 取得归档上下文。'
        if attempt['reclaimed']:
            return '复核原包回收确认，补齐归档交接并通知主调度重新探测来源盘。'
        if attempt['phase'] != 'finished':
            return '等待同一 lease 的 finished 事件，交由执行者核对尚未完成的工作。'
        if not attempt['package']:
            return '沿该 lease 调用 submit-archive，记下返回的原包 ID。'
        if not attempt['receipt']:
            return '沿同一 lease 和包 ID 用 archive-wait 续订；失败按原包恢复。'
        if not attempt['verdict']:
            return '归档回执已登记，等待独立结算，再检查产物引用。'
        return '核对独立结算和引用，沿同一 lease 办理 release 或上报留存原因。'
    if role in ('code', 'review'):
        if role == 'review' and not focus['commit']:
            return '取得待审的完整 SHA 和对应实现交接，再开始审查。'
        return envelope + '逐项核对必读材料和指定提交，按角色要求提交版本化交接。'
    if role == 'analysis':
        if not attempt:
            return '从 status 选择本次要结算的明确 lease，再补取本次执行交接和实际证据。'
        if attempt['phase'] not in ('finished', 'failed', 'evaluation_needed'):
            return '复核该 lease 的终态后开始结算。'
        if attempt['verdict']:
            return '复核已登记的结论和证据，完成交接并交回写入权。'
        return envelope + '核对本次和参考证据，登记独立结算及下一轮建议。'
    if not attempt:
        if stage in ('next', 'explore') and not focus['prior']:
            return '从 status 选定上一轮证据的 prior_lease，再确定下一项和比较条件。'
        if not focus['comparison']:
            return '从 status 核对待覆盖项目和预算，确认本次比较及其参考，再准备、领取租约。'
        return envelope + '检查实际节点、准备的提交、同机参考及容量，再领取租约。'
    if attempt['phase'] == 'unknown' or (stage == 'resume' and attempt['phase'] in ('leased', 'running')):
        return '先用原 lease reconcile；有在途进程时接续 watch。'
    if attempt['phase'] == 'leased':
        return envelope + '核对本次租约和启动条件，再用原 lease start。'
    if attempt['phase'] == 'running':
        return '接续原 lease 的 watch，等待确认的阶段或终态事件。'
    if attempt['phase'] == 'evaluation_needed':
        return '核对缺失评价，补评使用原 lease 的 retry_evaluation。'
    return '核对终态及产物，登记该 attempt 的终态交接并交回写入权。'


def render_context(batch, focus, guide, research, cli):
    role, stage, binding = (focus[key] for key in ('role', 'stage', 'binding'))
    directory = batch.directory
    plan = input_path(directory, binding.get('plan_ref', binding.get('plan')))
    if focus['indexed'] and plan_digest(plan) != binding['plan_sha256']:
        raise StateError('Scientific plan version differs from the frozen plan_sha256; restore the bound files')
    archived = directory / 'guidance' / 'harness'
    index = next((p for p in (directory / 'INDEX.md', archived / 'INDEX.md') if p.is_file()), guide / 'INDEX.md')
    driver = guide / 'prompts' / '实验驱动.md'
    lines = [f"# HER-GF 批次 {binding['batch']} · {ROLE_LABEL[role]} · {STAGE_LABEL[stage]}", '',
             f'角色: {role} · 阶段 {stage}', f'状态库: {batch.path}',
             f"状态命令　python -B {cli} --batch {binding['batch']} status",
             f'批次方案　{file_link(plan)}']
    if 'plan_ref' in binding:
        lines.append(f"方案 SHA-256　{binding['plan_sha256']}")
    if family := focus['family']:
        exp = family['exp']
        lines.extend([f'实验　{exp} · {family["folder"]}', f'所有权版本　{family["version"]}',
                      f'当前所有者　{family["owner"] or "未分配"}',
                      f'有效尝试　已用 {focus["used"]} / 预留 {focus["reserved"]} / 上限 {family["allowance"]}',
                      f'待覆盖项目　{", ".join(focus["pending"]) or "无"}'])
        if focus['plan_section']:
            lines.append(f"方案章节　{focus['plan_section']}")
    if focus['session'] is None:
        lines.append('这是派发正文。主调度登记实际会话及当前许可后，按已获写入权办理。')
    if focus['task']:
        lines.append(f"本次要回答　{focus['task']}")
    if cmp := focus['comparison']:
        lines.append(f"本次比较　{cmp['id']} · 计划项 {cmp['item'] or '参考或未绑定项目'}")
        if cmp['reference']:
            lines.append(f"参考比较　{cmp['reference']}")
            if not focus['reference']:
                lines.append('此上下文没有已固定的参考 lease；先核对当次同机参考及其证据。')
    lines.append(f"固定基线　{binding['baseline']}")
    if focus['commit']:
        lines.append(f"实际提交　{focus['commit']}")
    if revision := focus.get('revision'):
        lines.extend([f"一次修订准入　首审 SHA {revision['of']}",
                      f"原实现者验证记录　{revision['verification']}"])
    if attempt := focus['attempt']:
        req = attempt['request']
        lines.extend([f"本次租约　{attempt['lease']} · attempt {attempt['number']} · {attempt['phase']}",
                      f"节点与路由　{attempt['node']} · {attempt['route']}",
                      f"云端 checkout　{attempt['checkout']}", f"运行目录　{attempt['root']}",
                      f"运行相对路径　{req['relative']}",
                      f"任务配置　{attempt['config_path']}"])
        if req.get('resume_lease'):
            lines.append(f"原续训租约　{req['resume_lease']}")
        if attempt['package']:
            package = attempt['package']
            lines.append(f"归档包　{package['id']} · {package['name']} · SHA-256 {package['sha256']}")
        else:
            lines.append('归档包　待登记')
        if attempt['receipt']:
            receipt = attempt['receipt']
            lines.append(f"归档回执　{receipt['stage']} · 目标 {receipt['drive_folder']}")
        else:
            lines.append('归档回执　未登记')
        for name in ('summary', 'evaluation', 'benchmark', 'model', 'reason'):
            if name in attempt['result']:
                lines.append(f"本次 {name}　{attempt['result'][name]}")
        if attempt['evidence']:
            lines.append(f"本次结算证据　{file_link(directory / attempt['evidence'])}")
    elif role == 'archive':
        pending = [row for row in batch.status()['attempts'] if row['phase'] == 'finished'
                   and row['reclaim_state'] not in ('released', 'retained')]
        lines.append(f'待归档或待回收　{len(pending)} 项。全部任务及留存原因见 status。')
        for row in pending[:8]:
            lines.append(f"- {row['node']} · {row['lease']} · {row['reclaim_state']}")
    if focus['reference']:
        lines.extend(evidence_lines(directory, '固定参考', focus['reference']))
    if focus['prior']:
        lines.extend(evidence_lines(directory, '上一轮', focus['prior']))

    lines.extend(['', '## 本阶段必读', '',
                  f'- 角色指南 {file_link(guide / "agents" / GUIDES[role])}',
                  f'- 执行规范 {file_link(guide / "SPEC.md")}',
                  f'- 批次阅读索引 {file_link(index)}'])
    if role == 'root':
        lines.append(f'- 框架入口 {file_link(guide / "README.md")} · {file_link(guide / "REQUIREMENTS.md")}')
        for filename in (directory / 'binding.json', directory / binding.get('matrix', 'matrix.json')):
            if filename.is_file():
                lines.append(f'- 本批 {file_link(filename)}')
    if role in ('root', 'execute', 'analysis'):
        lines.append(f'- 调度与状态协议 {file_link(guide / "services" / "调度与状态.md")}')
    if role == 'execute':
        lines.append(f'- 单卡事件协议 {file_link(guide / "services" / "单卡运行与事件.md")}')
    if role in ('root', 'archive'):
        lines.append(f'- 网盘回传与回收 {file_link(guide / "services" / "回传与归档.md")}')
    if role == 'archive':
        for resource in ('docs/agent/cloud/project/HER-GF/experiments/数据管理规范.md',
                         'docs/agent/local/research-transfer.md'):
            path = research / resource
            if path.is_file():
                lines.append(f'- {file_link(path)}')
    if family:
        if focus['plan_section']:
            lines.append(f"- 本族执行范围 {reading_line(plan.parent, {'doc': focus['plan_section']}, binding['baseline'])}")
        else:
            saved = archived / 'experiments' / family['folder'] / '执行单.md'
            card = saved if saved.is_file() else Path(family['card'])
            lines.append(f'- 本族执行单 {file_link(card)}')
            if not focus['handoffs'] and not attempt and not focus['commit'] and family['handoff']:
                lines.append(f"- 历史族级交接 {file_link(directory / family['handoff'])}")
    for item in focus['reading']:
        lines.append('- ' + reading_line(plan.parent, item, focus['commit'] or binding['baseline']))
    for kind in ROLE_HANDOFFS[role]:
        if handoff := focus['handoffs'].get(kind):
            lines.append(f"- {HANDOFFS[kind]}交接 · {handoff['subject']} · {file_link(directory / handoff['path'])}")
    if role == 'review' and focus['commit'] and 'implementation' not in focus['handoffs']:
        lines.append('- 该 SHA 的实现交接尚未登记。')
    if role in ('analysis', 'archive') and attempt and 'finished' not in focus['handoffs']:
        lines.append('- 该 attempt 的终态交接尚未登记，请按原租约核对状态和产物。')

    lines.extend(['', '## 执行步骤和交接', '', markdown_section(driver, STAGE_LABEL[stage]), '',
                  markdown_section(driver, ROLE_LABEL[role])])
    if role in ('code', 'review'):
        lines.extend(['', markdown_section(guide / 'prompts' / '实现与审查.md', '共同要求')])
    if stage == 'explore' or focus.get('assignment_stage') == 'explore':
        lines.extend(['', markdown_section(guide / 'prompts' / '探索.md', '探索要求')])
    lines.extend(['', '## 当前下一步', '', next_action(focus)])
    return '\n'.join(lines)
