"""Standalone quality history and optional Yield selection, Python stdlib only."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

if __package__:
    from .trace_client import Client, QueryError, quality_query
    from .report import markdown
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from trace_client import Client, QueryError, quality_query
    from report import markdown

SECTIONS = {'id_history': ['id_history'], 'trend_history': ['trend_history'],
            'both': ['id_history', 'trend_history']}
BATCH_SIZE = 1000


def _targets(client, product, lots, sheets, from_yield, filters):
    if lots or sheets:
        if not product or from_yield or filters:
            raise QueryError('手动查询需要产品和至少一个 ID，请勿混用入库筛选。')
        if any(not isinstance(v, str) or not v.strip() for v in (*lots, *sheets)):
            raise QueryError('请使用非空文本编号。')
        ids = {'lot': {v.strip(): [] for v in lots}, 'sheet': {v.strip(): [] for v in sheets}}
        return dict(complete=True, ids={product: ids})
    if not (from_yield or filters):
        raise QueryError('请指定产品和 Lot 或 Sheet ID，或显式使用 --from-yield 查询入库预警。')
    if __package__:
        from .trace_id_history import from_yield as selected_ids
    else:
        from trace_id_history import from_yield as selected_ids
    return selected_ids(client, product, filters)


def _batches(product, ids, section):
    typed = [(kind, value) for kind in ('lot', 'sheet') for value in ids[kind]]
    for pos in range(0, len(typed), BATCH_SIZE):
        payload = {'product': product, 'sections': SECTIONS[section]}
        for kind, value in typed[pos:pos+BATCH_SIZE]:
            payload.setdefault(kind + '_ids', []).append(value)
        yield payload


def run(*, product=None, lots=(), sheets=(), from_yield=False, section='id_history',
        client=None, **filters):
    product = (product or '').strip().upper()
    filters = {k: v for k, v in filters.items() if v is not None and v != ''}
    client = client or Client()
    result = _targets(client, product, lots, sheets, from_yield, filters)
    result['queries'] = []
    for name, ids in result['ids'].items():
        for payload in _batches(name, ids, section):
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
    parser.add_argument('--product')
    parser.add_argument('--lot-id', dest='lots', action='append', default=[], help='手动查询，可重复')
    parser.add_argument('--sheet-id', dest='sheets', action='append', default=[], help='手动查询，可重复')
    parser.add_argument('--section', choices=SECTIONS, default='id_history', help='默认 ID 超规，both 合查')
    parser.add_argument('--format', choices=('markdown', 'json'), default='markdown')
    source = parser.add_argument_group('可选入库来源')
    source.add_argument('--from-yield', action='store_true', help='通过入库追溯 API 获取目标 ID')
    source.add_argument('--kind', choices=('lot', 'trend'))
    for field in ('factory', 'start-date', 'end-date', 'defect-group', 'defect-desc'):
        source.add_argument('--' + field)
    source.add_argument('--limit', type=int, help='入库 API 每页条数，自动翻页')
    args = vars(parser.parse_args())
    output = args.pop('format')
    try:
        result = run(**args)
        print(markdown(result) if output == 'markdown' else json.dumps(result, ensure_ascii=False, allow_nan=False))
        return 0 if result['complete'] else 2
    except QueryError as exc:
        print(json.dumps({'error': str(exc)}, ensure_ascii=False))
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, OSError, RuntimeError, OverflowError):
        print('{"error":"追溯数据不可用，请检查输入和发布状态。"}')
    return 1


if __name__ == '__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    raise SystemExit(main())
