"""Standalone quality history and optional Yield selection, Python stdlib only."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

if __package__:
    from .trace_client import MODULES, Client, QueryError, quality_query
    from .report import html_report, save_report, validate_report_path
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from trace_client import MODULES, Client, QueryError, quality_query
    from report import html_report, save_report, validate_report_path

SECTIONS = ('id_history', 'trend_history', 'both')
BATCH_SIZE = 1000


def _targets(client, product, lots, sheets, from_yield, filters):
    if lots or sheets:
        if from_yield or filters:
            raise QueryError('手动输入 ID 时请勿混用入库筛选。')
        if any(not isinstance(v, str) or not v.strip() for v in (*lots, *sheets)):
            raise QueryError('请使用非空文本编号。')
        ids = {'lot': {v.strip(): [] for v in lots}, 'sheet': {v.strip(): [] for v in sheets}}
        return dict(complete=True, ids={product or '*': ids})
    if not (from_yield or filters):
        raise QueryError('请指定 Lot 或 Sheet ID，或显式使用 --from-yield 查询入库预警。')
    if __package__:
        from .trace_id_history import from_yield as selected_ids
    else:
        from trace_id_history import from_yield as selected_ids
    return selected_ids(client, product, filters)


def _batches(product, ids, section, modules):
    typed = [(kind, value) for kind in ('lot', 'sheet') for value in ids[kind]]
    for pos in range(0, len(typed), BATCH_SIZE):
        payload = {}
        if product:
            payload['product'] = product
        if section != 'both':
            payload['sections'] = [section]
        if modules:
            payload['modules'] = modules
        for kind, value in typed[pos:pos+BATCH_SIZE]:
            payload.setdefault(kind + '_ids', []).append(value)
        yield payload


def run(*, product=None, lots=(), sheets=(), from_yield=False, section='both',
        modules=None, client=None, **filters):
    if section not in SECTIONS:
        raise QueryError('查询项目无效。')
    if modules is not None and (not isinstance(modules, (list, tuple)) or any(m not in MODULES for m in modules)):
        raise QueryError('请按列表指定追溯模块，可选 ' + '、'.join(MODULES) + '。')
    selected = list(dict.fromkeys(modules or ()))
    product = (product or '').strip().upper()
    filters = {k: v for k, v in filters.items() if v is not None and v != ''}
    client = client or Client()
    result = _targets(client, product, lots, sheets, from_yield, filters)
    result['queries'] = []
    for name, ids in result['ids'].items():
        for payload in _batches(name if 'traces' in result else product, ids, section, selected):
            query = quality_query(client, payload)
            query['inputs'] = {k: v for k, v in payload.items() if k.endswith('_ids')}
            if 'traces' in result:
                for event in query['matches']:
                    refs = {ref for i in event['matched_inputs'] for ref in ids[i['type']][i['id']]}
                    event['source_refs'] = sorted(refs)
            if not query['meta']['complete'] or query['meta']['failed_sources']:
                result['complete'] = False
            result['queries'].append(query)
    result['queried_at'] = datetime.now(timezone.utc).isoformat(timespec='seconds')
    return result


def main():
    parser = argparse.ArgumentParser(description='按 Lot、Sheet 或入库超规 ID 查询超规和趋势历史')
    parser.add_argument('--product', help='可选，默认查询全部启用产品')
    parser.add_argument('--lot-id', dest='lots', action='append', default=[], help='手动查询，可重复')
    parser.add_argument('--sheet-id', dest='sheets', action='append', default=[], help='手动查询，可重复')
    parser.add_argument('--section', choices=SECTIONS, default='both', help='默认合查所有适用项目')
    parser.add_argument('--module', dest='modules', choices=MODULES, action='append',
                        help='指定追溯模块，可重复。默认查询所有适用模块')
    parser.add_argument('--format', choices=('html', 'json'), default='html')
    parser.add_argument('--report-file', type=Path, help='同时保存标准 HTML 报告（.html），目标文件须不存在')
    source = parser.add_argument_group('可选入库来源')
    source.add_argument('--from-yield', action='store_true', help='通过入库追溯 API 获取目标 ID')
    source.add_argument('--kind', choices=('lot', 'trend'))
    for field in ('factory', 'start-date', 'end-date', 'defect-group', 'defect-desc'):
        source.add_argument('--' + field)
    source.add_argument('--limit', type=int, help='入库 API 每页条数，自动翻页')
    args = vars(parser.parse_args())
    output = args.pop('format')
    target = args.pop('report_file')
    try:
        if target:
            try:
                validate_report_path(target)
            except ValueError as exc:
                raise QueryError(str(exc)) from None
        result = run(**args)
        report = html_report(result) if output == 'html' or target else ''
        rendered = report if output == 'html' else json.dumps(result, ensure_ascii=False, allow_nan=False) + '\n'
        if target:
            try:
                save_report(target, report)
            except FileExistsError:
                raise QueryError('报告文件已存在，请更换文件名。') from None
            except OSError:
                raise QueryError('报告保存失败，请检查目标目录和写入权限。') from None
        sys.stdout.write(rendered)
        return 0 if result['complete'] else 2
    except QueryError as exc:
        print(json.dumps({'error': str(exc)}, ensure_ascii=False))
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, OSError, RuntimeError, OverflowError):
        print('{"error":"追溯数据不可用，请检查输入和发布状态。"}')
    return 1


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    raise SystemExit(main())
