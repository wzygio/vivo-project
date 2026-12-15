"""Public event identity and evidence rules independent of transport and file layout."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import hashlib
import json
from typing import Any

import pandas as pd


@dataclass(frozen=True)
class PublicEventFilter:
    """One resolved product, source and event type after caller authorization."""

    product: str
    sub_domain: str
    event_type: str
    start_date: date | None = None
    end_date: date | None = None
    entity_type: str | None = None
    entity_id: str | None = None
    step_id: str | None = None
    parameter_name: str | None = None
    layer: str | None = None


class ResultUnavailable(ValueError):
    """A source cannot satisfy the complete public contract."""


def _text(value: Any) -> str:
    return '' if value is None or pd.isna(value) else str(value).strip()


def _released(value: Any) -> bool:
    return _text(value).lower() in {'false', '0', '0.0', 'no', 'n'}


def normalize_sheet_ids(value: object) -> list[str]:
    """Preserve textual Sheet identity while canonicalizing an entire membership."""
    if not isinstance(value, list) or not value:
        raise ValueError('Capability Sheet membership is required')
    members: set[str] = set()
    for item in value:
        if not isinstance(item, str) or not item.strip() or len(item.strip()) > 128:
            raise ValueError('Invalid capability Sheet identity')
        members.add(item.strip())
    return sorted(members)


def released_rows(result: dict) -> list[dict]:
    """An incomplete publication must never appear as a successful empty result."""
    if (result.get('state') == 'error'
            or result.get('metadata', {}).get('availability') == 'missing'
            or result.get('release_evidence') is False):
        raise ResultUnavailable('Published result unavailable')
    records = result.get('release_records', result.get('records'))
    if not isinstance(records, pd.DataFrame):
        raise ResultUnavailable('Published result unavailable')
    if 'flag' not in records:
        raise ResultUnavailable('Published release evidence unavailable')
    if records.empty:
        return []
    return records.loc[records['flag'].map(_released)].to_dict('records')


def event_identity(query: PublicEventFilter, row: dict) -> dict:
    if query.event_type in ('CPK', 'CPM'):
        return _capability_identity(query, row)
    domain = query.sub_domain
    boundary = None
    precision = 'second'
    if domain in ('SPC', 'CTQ', 'AOI_TT', 'AOI_RS'):
        point = domain == 'AOI_RS' or (domain == 'AOI_TT' and 'chart_kind' in row)
        entity_type = _text(row.get('chart_kind')) if point else 'sheet'
        entity_id = _text(row.get('point_id' if point else 'sheet_id'))
        parameter = _text(row.get({'AOI_RS': 'rs_code', 'AOI_TT': 'tt_name'}.get(domain, 'param_name')))
        stamp = row.get('start_time' if domain == 'AOI_TT' else 'sheet_start_time')
        factory, step = _text(row.get('factory')).upper(), _text(row.get('step_id'))
        boundary = _text(row.get('oos_type' if query.event_type == 'OOS' else 'ooc_type')) or None
    elif domain == 'Q-Time':
        entity_type, entity_id = 'lot', _text(row.get('lot_id'))
        parameter = _text(row.get('step_desc'))
        factory, step = _text(row.get('shop')).upper(), _text(row.get('f_step'))
        stamp = pd.to_datetime(_text(row.get('timekey'))[:14], format='%Y%m%d%H%M%S', errors='coerce')
    elif domain == 'Yield':
        entity_type, entity_id = 'lot', _text(row.get('超规 Lot ID'))
        parameter = _text(row.get('异常 Code'))
        factory, step = _text(row.get('factory')).upper(), ''
        if not factory:
            raise ResultUnavailable('Published Yield factory unavailable')
        stamp = pd.to_datetime(row.get('入库时间'), format='%Y/%m/%d', errors='coerce')
        precision = 'day'
    else:
        raise ResultUnavailable('Unknown published source')
    if not entity_id or not parameter or entity_type not in ('sheet', 'lot'):
        raise ResultUnavailable('Required published identity unavailable')
    timestamp = pd.to_datetime(stamp, errors='coerce')
    if pd.isna(timestamp):
        raise ResultUnavailable('Required event time unavailable')
    timestamp = timestamp.tz_localize('Asia/Shanghai') if timestamp.tzinfo is None else timestamp.tz_convert('Asia/Shanghai')
    # A source that only published a date is represented as a date, never a
    # fabricated exact occurrence timestamp at midnight.
    occurred_at = timestamp.date().isoformat() if precision == 'day' else timestamp.isoformat()
    return dict(entity_type=entity_type, entity_id=entity_id, parameter_name=parameter,
                factory=factory, step_id=step or None, occurred_at=occurred_at,
                boundary=boundary)


def _capability_identity(query: PublicEventFilter, row: dict) -> dict:
    factory = _text(row.get('factory')).upper()
    step, parameter = _text(row.get('step_id')), _text(row.get('param_name'))
    period_type, period_label = _text(row.get('period_type')), _text(row.get('period_label'))
    if not factory or not step or not parameter:
        raise ResultUnavailable('Required capability identity unavailable')
    start = pd.to_datetime(row.get('calendar_start'), errors='coerce')
    end = pd.to_datetime(row.get('calendar_end'), errors='coerce')
    if pd.isna(start) or pd.isna(end):
        raise ResultUnavailable('Required capability period unavailable')
    # Identity contains only the visible business keys, not values or files.
    keys = (query.event_type, query.product, factory, step, parameter, period_type, period_label)
    digest = hashlib.sha256(json.dumps(keys, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
    return dict(entity_type='capability', entity_id='capability:' + digest,
                parameter_name=parameter, factory=factory, step_id=step,
                occurred_at=end.date().isoformat(), boundary='spec',
                metric_value=row.get(query.event_type.lower()), lower_bound=row.get('lower_bound'),
                period_type=period_type, period_label=period_label,
                period_start_date=start.date(), period_end_date=end.date())
