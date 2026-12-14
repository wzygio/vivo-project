"""Publish Sheet selections from the complete report, never from a filtered rerun."""
from __future__ import annotations

from collections import defaultdict

from src.yield_domain.core.sheet_lot.trace import select_sheets


def build_trace_index(sheet: dict) -> dict:
    base = sheet['group_level_summary_for_chart']
    if base.empty or base.sheet_id.duplicated().any() or base.lot_id.isna().any():
        raise ValueError('Invalid Sheet roster')
    if any(not isinstance(v, str) or not v or v != v.strip() or len(v) > 128
           for column in ('lot_id', 'sheet_id') for v in base[column]):
        raise ValueError('Invalid manufacturing identifier')
    roster = defaultdict(dict)
    for lot, name, total in base[['lot_id', 'sheet_id', 'total_panels']].itertuples(index=False, name=None):
        roster[lot][name] = total
    index = {lot: {} for lot in roster}
    fields = ['lot_id', 'sheet_id', 'defect_desc', 'defect_panel_count', 'defect_rate']
    for group, frame in sheet['code_level_details'].items():
        if frame.empty:
            continue
        facts = defaultdict(dict)
        for lot, name, code, count, rate in frame[fields].itertuples(index=False, name=None):
            target = facts[lot, code]
            if (not isinstance(code, str) or not code.strip() or name not in roster[lot]
                    or name in target or count < 0 or rate < 0):
                raise ValueError('Invalid Sheet detail')
            target[name] = (count, rate)
        # Group rates use the same reaggregated counts as the report chart.
        prefix = group.lower()
        columns = ['lot_id', 'sheet_id', prefix + '_count', prefix + '_rate']
        for lot, name, count, rate in base[columns].itertuples(index=False, name=None):
            facts[lot, ''][name] = (count, rate)
        for (lot, code), values in facts.items():
            rows = [(name, total, *values.get(name, (0, 0))) for name, total in roster[lot].items()]
            ids, method = select_sheets(rows)
            if ids:
                index[lot].setdefault(group, {})[code] = {'sheet_ids': ids, 'selection': method}
    return index
