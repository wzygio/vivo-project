"""Display API summaries, evidence and optional caller-side references."""
from __future__ import annotations

from html import escape

STATUS = {'hit': '命中', 'no_match': '已覆盖未命中', 'no_control_limit': '缺少控制限',
          'not_applicable': '不适用', 'unavailable': '数据不可用', 'partial': '部分覆盖'}
SECTION = {'id_history': 'ID 超规', 'trend_history': '趋势与批次关联'}
SOURCE = {'official': '正式', 'replay': '历史回算', 'clue': '待核实线索'}
REASON = {
    'sheet_required': '需补充 Sheet ID', 'sheet_length': '趋势查询仅适用 11 位 Sheet ID',
    'source_changed': '数据已更新，请重新查询', 'result_unavailable': '该来源暂不可用',
    'membership_unverified': '周期成员未核实', 'batch_unverified': '批次关联未核实',
    'no_batch_evidence': '缺少批次证据', 'material_unverified': '材料实耗批次未核实',
    'source_incomplete': '来源数据不完整',
    'factory_coverage_incomplete': '部分厂别缺少规格或成员',
    'snapshot_specifications': '按历史规格快照回算',
    'membership_incomplete': '部分日期缺少成员证据',
    'membership_unavailable': '暂无可核实的成员记录',
}


def reason_text(item):
    reason = item.get('reason')
    return REASON.get(reason, '数据范围待核实') if reason else '—'


def windows(items):
    return '，'.join(f'{w[0]} 至 {w[1]}' if isinstance(w, (list, tuple)) and len(w) == 2
                    else show(w) for w in items or ()) or '—'


def refs(indexes):
    return ', '.join(str(i + 1) for i in sorted(set(indexes))) or '—'


def show(value):
    if value is None or value == '':
        return '—'
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, list):
        return '、'.join(map(show, value)) or '—'
    if isinstance(value, dict):
        return '，'.join(f'{k} {show(v)}' for k, v in value.items()) or '—'
    return str(value)


def evidence(event):
    values = []
    for item in event.get('evidence', []):
        boundary = str(item.get('boundary') or '').upper()
        value, limit = item.get('value'), item.get('limit')
        if boundary in {'LOWER', 'UPPER'} and limit is not None:
            sign = '<' if boundary == 'LOWER' else '>'
            values.append(f"{item['measure']} {show(value)} {sign} {show(limit)}")
        elif boundary in {'USL', 'UCL', 'LSL', 'LCL', 'SPEC', 'Q_SPEC'} and limit is not None:
            sign = '<' if boundary in {'LSL', 'LCL'} else '>'
            values.append(f'{show(value)} {sign} {boundary} {show(limit)}')
        else:
            values.append(f"{item.get('measure', '')} {show(value)} {boundary} {show(limit)}".strip())
    return ' / '.join(values) or '—'


def _cell(value):
    text = escape(show(value), quote=False).replace(' &gt; ', ' > ').replace(' &lt; ', ' < ')
    return ' '.join(text.splitlines()).replace('|', r'\|')


def _row(*fields):
    return '| ' + ' | '.join(_cell(v) for v in fields) + ' |'


def _table(columns, rows):
    return [_row(*columns), _row(*(['---'] * len(columns))), *[_row(*row) for row in rows], '']


def _overview(query):
    meta, counts = query['meta'], query['summary']
    yield f"查询项目　{_cell([SECTION[name] for name in meta['sections']])}　　追溯模块　{_cell(meta['modules'])}"
    yield ''
    yield (f"输入 {counts['input_count']} 个，命中 {counts['matched_count']} 个，"
           f"共 {counts['event_count']} 个事件。")
    if not meta['complete'] or meta['failed_sources']:
        yield '追溯数据存在缺口。' + _cell(meta['failed_sources'])
    yield ''
    yield from _table(
        ['范围', '命中对象', '事件', '正式', '历史回算', '待核实线索'],
        [(SECTION[name], s['matched_count'], s['event_count'], s['official'], s['replay'], s['clue'])
         for name, s in counts['by_section'].items()])
    yield '### 数据覆盖'
    yield ''
    yield from _table(
        ['产品', '范围', '监控因子', '状态', '说明', '覆盖区间', '缺口'],
        [(c['product'], SECTION[c['section']], c['factor'], STATUS[c['status']],
          reason_text(c), windows(c.get('windows')), windows(c.get('gaps')))
         for c in query['coverage']])


def _details(query, include_refs):
    for name, title in SECTION.items():
        if name not in query['meta']['sections']:
            continue
        yield f'### {title}'
        yield ''
        groups = [k for k in SOURCE if any(e['section'] == name and e['source'] == k for e in query['matches'])]
        if not groups:
            yield '未返回命中明细。请结合数据覆盖和缺口判断。'
            yield ''
        for source in groups:
            yield '#### ' + SOURCE[source]
            yield ''
            columns = ['产品', '事件', '因子', '关联输入', '实际对象', '命中 Glass', '厂别', '站点', '参数', '时间或周期', '依据']
            if include_refs:
                columns.append('入库序号')
            details = []
            for event in query['matches']:
                if event['section'] != name or event['source'] != source:
                    continue
                linked = [f"{i['type']} {i['id']}" for i in event['matched_inputs']]
                row = [event['product'], event['event_id'], event['factor'], linked, event.get('entity_id'), event.get('glass_ids'),
                       event.get('factory'), event.get('step_id'), event.get('parameter'),
                       event.get('period') or event.get('occurred_at'), evidence(event)]
                if include_refs:
                    row.append(refs(event['source_refs']))
                details.append(row)
            yield from _table(columns, details)


def markdown(result):
    lines = ['# 不良追溯报告', '', '查询完成' if result['complete'] else '**部分结果，存在数据缺口**',
             '', f"查询时间（UTC） {_cell(result['queried_at'])}", '']
    include_refs = 'traces' in result
    if include_refs:
        lines.extend(['## 入库预警', '', _cell(result['period'][0]) + ' 至 ' + _cell(result['period'][1])
                      + '（不含结束时刻），读取时间 ' + _cell(result['yield_read_at']), ''])
        if not result['yield_complete']:
            lines.append('入库取号存在缺口。' + _cell(result['failed_sources']))
        if not result['traces']:
            lines.append('该范围没有入库预警。' if result['yield_complete'] else '未取得可用的入库 ID。')
        else:
            lines.extend(_table(
                ['序号', '产品', '入库周', '类型', '厂别', '缺陷分组', '不良描述', 'Lot 数', '未选片 Lot 数'],
                [(i, t['product'], t['iso_week'], t['kind'], t['factory'], t['defect_group'], t.get('defect_desc'),
                  len(t['lots']), sum(not lot['sheet_ids'] for lot in t['lots']))
                 for i, t in enumerate(result['traces'], 1)]))
    queries = result['queries']
    if len(queries) > 1:
        lines.extend(['按请求分别列出摘要，同一事件可能出现在多个批次，请勿直接累加。', ''])
    for index, query in enumerate(queries, 1):
        meta = query['meta']
        lines.extend([f"## {_cell(meta['products'])} · 第 {index} 批", '', *_overview(query),
                      *_details(query, include_refs),
                      f"查询标识 {_cell(meta['query_id'])}　数据版本 {_cell(meta['version'])}", ''])
    if queries:
        lines.append('未命中仅限已覆盖范围。周期或批次关联不能证明单片超规，也不能证明缺陷原因。')
    return '\n'.join(lines)
