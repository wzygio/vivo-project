"""Deterministic ISO-week membership and Sheet selection on report facts."""
from __future__ import annotations

from collections.abc import Iterable
import json
from math import isfinite

import pandas as pd


def normalized_ids(values: Iterable[str]) -> list[str]:
    ids = set()
    for value in values:
        if not isinstance(value, str) or not value.strip() or len(value.strip()) > 128:
            raise ValueError("Invalid manufacturing identifier")
        ids.add(value.strip())
    return sorted(ids)


def encode_lots(values: list[str]) -> str:
    if not isinstance(values, list):
        raise ValueError("Expected a Lot list")
    encoded = json.dumps(normalized_ids(values), ensure_ascii=False, separators=(',', ':'))
    if len(encoded) > 32767:
        raise ValueError("Lot membership exceeds Excel cell capacity")
    return encoded


def weekly_lots(panel: pd.DataFrame) -> dict[str, list[str]]:
    if panel.empty:
        return {}
    entries = panel[['warehousing_time', 'lot_id']].drop_duplicates()
    dates = pd.to_datetime(entries.warehousing_time, format='%Y%m%d')
    if dates.isna().any():
        raise ValueError("Missing warehousing date")
    return {week: normalized_ids(group.lot_id)
            for week, group in entries.groupby(dates.dt.strftime('%G-W%V'))}


def select_sheets(rows: list[tuple[str, int, int, float]]) -> tuple[list[str], str]:
    """Each tuple is Sheet ID, total Panels, defective Panels and final loss rate."""
    if not rows:
        return [], 'none'
    if len(normalized_ids(r[0] for r in rows)) != len(rows):
        raise ValueError("Duplicate Sheet")
    if any(not all(map(isfinite, (n, count, rate))) or n <= 0 or count < 0 or rate < 0
           for _, n, count, rate in rows):
        raise ValueError("Invalid Sheet measurements")
    baseline = sum(n * rate for _, n, _, rate in rows) / sum(n for _, n, _, _ in rows)
    hot = sorted(s for s, _, count, rate in rows if count >= 3 and rate > 0 and rate >= 2 * baseline)
    if hot:
        return hot, 'concentrated'
    positive = sorted(s for s, _, _, rate in rows if rate > 0)
    return positive, 'positive' if positive else 'none'
