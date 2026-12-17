"""Display API summaries, evidence and optional caller-side references."""
from __future__ import annotations

from collections import Counter
from html import escape
from pathlib import Path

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
        return '，'.join(f'{k} {show(value[k])}' for k in sorted(value)) or '—'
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


def _text(value):
    return escape(show(value))


def _table(columns, rows, *, coverage=False):
    yield '<div class="scroll"><table><thead><tr>'
    yield ''.join(f'<th scope="col">{_text(c)}</th>' for c in columns)
    yield '</tr></thead><tbody>'
    for row in rows:
        cells = [_text(v) for v in row]
        if coverage:
            state = cells[3]
            style = 'hit' if state == STATUS['hit'] else 'gap' if state != STATUS['no_match'] else ''
            if style:
                cells[3] = f'<span class="{style}">{state}</span>'
        yield '<tr>' + ''.join(f'<td>{v}</td>' for v in cells) + '</tr>'
    yield '</tbody></table></div>'


def _summary(result):
    yield '<section><h2>查询摘要</h2>'
    if not result['queries']:
        yield '<p>未取得可提交的 ID，未执行追溯查询。</p></section>'
        return
    rows = []
    for index, query in enumerate(result['queries'], 1):
        counts = query['summary']
        sources = Counter(event['source'] for event in query['matches'])
        limits = Counter(c['status'] for c in query['coverage'])
        notes = [f'{STATUS[k]} {limits[k]}' for k in ('unavailable', 'partial', 'no_control_limit', 'not_applicable')
                 if limits[k]]
        if not query['meta']['complete'] or query['meta']['failed_sources']:
            notes.insert(0, '部分结果')
        rows.append([index, query['meta']['products'], counts['input_count'], counts['matched_count'],
                     counts['event_count'], sources['official'], sources['replay'], sources['clue'], notes])
    yield from _table(['批次', '产品', '输入 ID', '命中 ID', '事件', '正式', '历史回算', '待核实线索',
                       '覆盖限制（产品与因子项数）'], rows)
    if len(rows) > 1:
        yield '<p class="note">同一事件可能出现在多个批次，请勿直接累加。</p>'
    yield '</section>'


def _yield_scope(filters):
    kinds = {'lot': 'Lot 超规', 'trend': '周趋势超规'}
    scope = [filters.get('product', '全部已授权产品'), kinds.get(filters.get('kind'), 'Lot 超规、周趋势超规')]
    for key, title in [('factory', '厂别'), ('defect_group', '缺陷分组'), ('defect_desc', '缺陷名称'),
                       ('start_date', '请求起日'), ('end_date', '请求止日')]:
        if filters.get(key):
            scope.append(f'{title} {filters[key]}')
    return '　·　'.join(scope)


def _yield_alerts(result):
    start, end = result['period']
    yield '<section><h2>入库预警</h2>'
    if 'yield_filters' in result:
        yield f'<p>入库筛选　{_text(_yield_scope(result["yield_filters"]))}</p>'
    yield (f'<p>实际查询区间　{_text(start)} 至 {_text(end)}（不含结束时刻），'
           f'读取时间 {_text(result["yield_read_at"])}</p>')
    if not result['yield_complete']:
        yield f'<p class="warning">入库取号存在缺口。{_text(result["failed_sources"])}</p>'
    if not result['traces']:
        if result['yield_complete']:
            yield '<p>未查到符合筛选条件的已公开有效入库预警。</p>'
            yield ('<p class="note">工作簿可能保留未放行、已撤回或明细不完整的历史记录。'
                   '本次查询未报告来源失败，仅凭空结果无法判断工作簿是否为空或数据是否延迟。</p>')
        else:
            yield '<p>未取得可用的入库 ID。来源不完整，无法确认有无符合条件的预警。</p>'
    else:
        yield from _table(
            ['序号', '产品', '入库周', '类型', '厂别', '缺陷分组', '不良描述', 'Lot 数', '未选片 Lot 数'],
            ((i, t['product'], t['iso_week'], t['kind'], t['factory'], t['defect_group'], t.get('defect_desc'),
              len(t['lots']), sum(not lot['sheet_ids'] for lot in t['lots']))
             for i, t in enumerate(result['traces'], 1)))
    yield '</section>'


def _overview(query):
    meta, counts = query['meta'], query['summary']
    sections = [SECTION[name] for name in meta['sections']]
    yield f'<p>查询项目　{_text(sections)}　　追溯模块　{_text(meta["modules"])}</p>'
    if not meta['complete'] or meta['failed_sources']:
        yield f'<p class="warning">追溯数据存在缺口。{_text(meta["failed_sources"])}</p>'
    rows = []
    for name, title in SECTION.items():
        if name in counts['by_section']:
            s = counts['by_section'][name]
            rows.append([title, s['matched_count'], s['event_count'], s['official'], s['replay'], s['clue']])
    yield from _table(['范围', '命中对象', '事件', '正式', '历史回算', '待核实线索'], rows)
    yield '<h3>数据覆盖</h3>'
    yield from _table(
        ['产品', '范围', '监控因子', '状态', '说明', '覆盖区间', '缺口'],
        ((c['product'], SECTION[c['section']], c['factor'], STATUS[c['status']],
          reason_text(c), windows(c.get('windows')), windows(c.get('gaps')))
         for c in query['coverage']), coverage=True)


def _event(event, source, include_refs):
    linked = [f"{i['type']} {i['id']}" for i in event['matched_inputs']]
    fields = [('关联输入', linked), ('实际对象', event.get('entity_id')), ('命中 Glass', event.get('glass_ids')),
              ('时间或周期', event.get('period') or event.get('occurred_at')), ('厂别', event.get('factory')),
              ('站点', event.get('step_id')), ('参数', event.get('parameter'))]
    if include_refs:
        fields.append(('入库序号', refs(event['source_refs'])))
    yield f'<article class="{source}">'
    yield (f'<p><span><strong>{_text(event["product"])}</strong> · {_text(event["factor"])}</span>'
           f'<b>依据　{_text(evidence(event))}</b></p>')
    yield '<dl>'
    for name, value in fields:
        yield f'<div><dt>{name}</dt><dd>{_text(value)}</dd></div>'
    yield '</dl>'
    yield f'<p class="note">事件 {_text(event["event_id"])}</p></article>'


def _details(query, include_refs):
    for name, title in SECTION.items():
        if name not in query['meta']['sections']:
            continue
        yield f'<h3>{title}</h3>'
        groups = {k: [] for k in SOURCE}
        for event in query['matches']:
            if event['section'] == name:
                groups[event['source']].append(event)
        if not any(groups.values()):
            yield '<p>未返回命中明细。请结合数据覆盖和缺口判断。</p>'
        for source, events in groups.items():
            if events:
                yield f'<h4>{SOURCE[source]}</h4>'
                for event in events:
                    yield from _event(event, source, include_refs)


def html_report(result):
    """Render a standalone, script-free HTML document from one verified result."""
    style = Path(__file__).with_name('report.css').read_text(encoding='utf-8')
    lines = [
        '<!doctype html>', '<html lang="zh-CN">', '<head>', '<meta charset="utf-8">',
        """<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">""",
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        '<title>不良追溯报告</title>', f'<style>{style}</style>', '</head>', '<body><main>',
        '<header><div><h1>不良追溯报告</h1>',
        f'<p>查询时间（UTC） {_text(result["queried_at"])}</p></div>',
        '<span class="status">查询完成</span>' if result['complete'] else
        '<span class="warning">部分结果，存在数据缺口</span>',
        '</header>', *_summary(result),
    ]
    include_refs = 'traces' in result
    if include_refs:
        lines.extend(_yield_alerts(result))
    for index, query in enumerate(result['queries'], 1):
        meta = query['meta']
        lines.extend([f'<section><h2>{_text(meta["products"])} · 第 {index} 批</h2>',
                      *_overview(query), *_details(query, include_refs),
                      f'<p class="version">查询标识 {_text(meta["query_id"])}　数据版本 {_text(meta["version"])}</p>',
                      '</section>'])
    lines.extend(['<footer><h2>判读说明</h2>',
                  '<p>命中 ID 只统计正式记录和历史回算关联的去重输入，待核实线索只计入事件数。</p>',
                  '<p>未命中仅限已覆盖范围。数据缺口、不适用和缺少控制限均不能判定为正常。</p>',
                  '<p>周期或批次关联不能证明单片超规，也不能证明缺陷原因。</p>',
                  '</footer></main></body>', '</html>', ''])
    return '\n'.join(lines)


def validate_report_path(path: Path) -> None:
    if path.suffix.lower() != '.html':
        raise ValueError('请使用 .html 扩展名保存追溯报告。')


def save_report(path: Path, content: str) -> None:
    """Write one complete UTF-8 report without replacing an earlier delivery."""
    validate_report_path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    stream = path.open('x', encoding='utf-8', newline='\n')
    try:
        with stream:
            stream.write(content)
    except (OSError, UnicodeError):
        path.unlink(missing_ok=True)
        raise
