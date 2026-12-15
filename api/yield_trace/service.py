"""Read released Yield alerts and match them to published Sheet selections."""
from __future__ import annotations

from datetime import date, datetime
import json
import logging
from collections.abc import Callable

from api.anomaly.pagination import SnapshotLimit
from api.anomaly.query import AllSourcesUnavailable
from api.yield_trace.publication import read_index
from api.yield_trace.schemas import TraceFailure, TraceLot, TraceQuery, TraceRecord
from src.shared_kernel.infrastructure.api_workbook_cache import BoundedWorkbookCache, WorkbookVersionError
from src.yield_domain.application.alert_results import YieldAlertResults, is_lot_released
from src.yield_domain.core.sheet_lot.trace import normalized_ids


def _percent(value: str) -> float:
    if not isinstance(value, str) or not value.endswith('%'):
        raise ValueError('Invalid published percentage')
    return float(value[:-1]) / 100


def _selection(index: dict, lot: str, group: str, code: str | None) -> TraceLot:
    if lot not in index or not isinstance(index[lot], dict):
        raise ValueError('Sheet roster unavailable')
    selection = index[lot].get(group, {}).get(code or '')
    if selection is None:
        return TraceLot(lot_id=lot, sheet_ids=[], selection='none')
    result = TraceLot(lot_id=lot, **selection)
    if (not result.sheet_ids or result.selection == 'none'
            or normalized_ids(result.sheet_ids) != result.sheet_ids):
        raise ValueError('Invalid Sheet publication')
    return result


class TraceService:
    def __init__(self, results: YieldAlertResults, hidden: Callable, index_reader: Callable = read_index):
        self.results = results
        self.hidden = hidden
        self.index_reader = index_reader

    def read(self, query: TraceQuery, products: tuple, factories: tuple, day: date,
             budget: int) -> tuple[list[dict], list[TraceFailure]]:
        records, failures = [], []
        kinds = (query.kind,) if query.kind else ('lot', 'trend')
        for product in products:
            for kind in kinds:
                try:
                    try:
                        rows = self._source(query, product, kind, factories, day)
                    except WorkbookVersionError:
                        rows = self._source(query, product, kind, factories, day)
                except (ValueError, TypeError, KeyError, OSError, AttributeError, OverflowError) as exc:
                    logging.getLogger(__name__).warning(
                        'YIELD_TRACE_UNAVAILABLE product=%s kind=%s cause=%s', product, kind, type(exc).__name__)
                    failures.append(TraceFailure(product=product, kind=kind))
                    continue
                budget -= len(json.dumps(rows, ensure_ascii=False, allow_nan=False).encode())
                if budget < 0:
                    raise SnapshotLimit('Trace result too large')
                records.extend(rows)
        if len(failures) == len(products) * len(kinds):
            raise AllSourcesUnavailable(failures)
        records.sort(key=lambda r: (r['iso_week'], r['warehousing_date'] or '', r['product'],
                                    r['kind'], r['defect_group'], r['defect_desc'] or '',
                                    r['lots'][0]['lot_id'] if r['lots'] else ''), reverse=True)
        return records, failures

    def _source(self, query: TraceQuery, product: str, kind: str, factories: tuple, day: date) -> list[dict]:
        if self.hidden(kind, product) or self.results.store.is_product_absent(product, kind):
            return []
        result = self.results.read(product, kind, day, start_date=query.start_date.isoformat(),
                                   end_date=query.end_date.isoformat(), check_freshness=False)
        if (result.status not in ('ready', 'no_data') or not result.release_evidence
                or result.release_records is None
                or (kind == 'trend' and result.metadata.get('release_schema_version') != 2)):
            raise ValueError('Missing release evidence')
        if result.release_records.empty:
            return []
        mapping = self.results.lot_factory_mapping() if kind == 'trend' else {}
        allowed = self.results.lot_ids_for_product(product)
        rows = []
        index = None
        for row in result.release_records.to_dict('records'):
            if not is_lot_released(row['flag']):
                continue
            group = row['defect_group']
            factory = mapping[group] if kind == 'trend' else row['factory']
            if not isinstance(factory, str) or not factory.strip():
                raise ValueError('Unknown factory')
            if factory not in factories or (query.defect_group and group != query.defect_group):
                continue
            if kind == 'lot':
                stamp = datetime.strptime(row['入库时间'], '%Y/%m/%d').date()
                code, level, ids = row['异常 Code'], 'code', normalized_ids([row['超规 Lot ID']])
                fields = dict(warehousing_date=stamp, iso_week=stamp.strftime('%G-W%V'),
                              rate=_percent(row['实际不良率']), spec_limit=_percent(row['管控规格线']))
            else:
                level = row['level']
                code = row['defect_desc'] if level == 'code' else None
                values = json.loads(row['lot_ids'])
                if not isinstance(values, list):
                    raise ValueError('Missing weekly membership')
                ids = normalized_ids(values)
                fields = dict(iso_week=row['time_period'], rate=row['curr_rate'],
                              previous_rate=row['prev_rate'], rules=json.loads(row['rules']))
            if level == 'code' and (not isinstance(code, str) or not code.strip()):
                raise ValueError('Unknown defect')
            if query.defect_desc and code != query.defect_desc:
                continue
            if allowed is not None and not set(ids).issubset(allowed):
                raise ValueError('Lot outside publication scope')
            if query.lot_id:
                if query.lot_id not in ids:
                    continue
                ids = [query.lot_id]
            if ids and index is None:
                index = self.index_reader(product, result.metadata)
            lots = [_selection(index, lot, group, code) for lot in ids]
            if query.sheet_id:
                lots = [lot for lot in lots if query.sheet_id in lot.sheet_ids]
                if not lots:
                    continue
            rows.append(TraceRecord(product=product, kind=kind, factory=factory, level=level,
                                    defect_group=group, defect_desc=code, lots=lots,
                                    **fields).model_dump(mode='json'))
        return rows


def build_trace_service(reader: BoundedWorkbookCache) -> TraceService:
    from src.shared_kernel.infrastructure.public_visibility import DISPLAY_NAMES, hidden_row
    from src.yield_domain.composition import build_yield_alert_results

    names = {'lot': DISPLAY_NAMES['Yield'], 'trend': 'Yield 趋势波动'}
    return TraceService(build_yield_alert_results(workbook_reader=reader),
                        lambda kind, product: hidden_row(reader, names[kind], product))
