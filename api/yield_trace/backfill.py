"""Backfill complete ISO weeks using local Yield snapshots only. Preview unless --apply."""
from __future__ import annotations

import argparse
from datetime import date, timedelta
import json
from pathlib import Path
import sys
from uuid import uuid4

import pandas as pd

from api.yield_trace.publication import publish_sheets
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.utils.excel_tools import replace_workbook_sheets
from src.yield_domain.application.report_cache import report_cache_scope
from src.yield_domain.composition import build_yield_alert_results
from src.yield_domain.core.sheet_lot.trace import encode_lots
from src.yield_domain.infrastructure.repositories.yield_repository import snapshot_only
from src.yield_domain.infrastructure.trend_alert_history import format_trend_sheet, trend_sheet


def add_memberships(frame: pd.DataFrame, periods: set[str], lots: dict) -> tuple[pd.DataFrame, int]:
    updated = frame.copy()
    mask = frame.period_scope.eq('weekly') & frame.time_period.isin(periods)
    if mask.any():
        updated.loc[mask, 'lot_ids'] = frame.loc[mask, 'time_period'].map(
            lambda week: encode_lots(lots.get(week, [])))
    return updated, int(mask.sum())


def backfill(products: list[str], monday: date, weeks: int, *, apply: bool = False) -> list[dict]:
    from src.yield_domain.application.yield_service import YieldAnalysisService as analysis

    if monday.weekday() != 0 or not 1 <= weeks <= 12:
        raise ValueError('Expected a Monday and 1 to 12 complete ISO weeks')
    start = monday - timedelta(weeks=weeks)
    periods = {(start + timedelta(weeks=i)).strftime('%G-W%V') for i in range(weeks)}
    results = build_yield_alert_results()
    store = results.store
    version = store.source_signature('trend')
    changes, report = {}, []
    for product in products:
        trend = store.read_product(product, 'trend')
        lot = store.read_product(product, 'lot')
        if not trend:
            raise ValueError('Missing trend publication')
        frame, meta = trend['records'], trend['metadata']
        if (meta.get('release_schema_version') != 2 or
                results.publication_status(product, 'trend', frame, meta, check_freshness=False) != 'ready'):
            raise ValueError('Trend publication invalid')
        target = frame.period_scope.eq('weekly') & frame.time_period.isin(periods)
        needs_sheets = bool((target & frame.history_eligible.eq(True)).any())
        if lot and not lot['records'].empty:
            days = pd.to_datetime(lot['records']['入库时间'], format='%Y/%m/%d')
            needs_sheets |= bool(((days >= pd.Timestamp(start)) & (days < pd.Timestamp(monday))).any())
        if not target.any() and not needs_sheets:
            continue
        config = ConfigLoader.load_config(product)
        folder = ConfigLoader.get_domain_resource_dir('yield_domain') / product
        signature = 'trace-offline-' + uuid4().hex
        context = analysis.build_cache_context(config, folder, resource_revision=signature)
        window = {k: context[k] for k in ('analysis_start_date', 'analysis_end_date')}
        if not (date.fromisoformat(window['analysis_start_date']) <= start < monday
                and monday <= date.fromisoformat(window['analysis_end_date']) + timedelta(days=1)):
            raise ValueError('Weeks outside snapshot window')
        with snapshot_only(), report_cache_scope():
            health = analysis.get_data_health(config, snapshot_signature=signature, **window)
            if health['status'] != 'fresh' or health['refreshed_at'] != meta['source_refreshed_at']:
                raise ValueError('Snapshot and trend publication differ')
            lots = analysis.get_weekly_lots(config, snapshot_signature=signature, **window)
            updated, count = add_memberships(frame, periods, lots)
            if count and not updated.equals(frame):
                changes[product] = trend_sheet(updated)
            sheet_lots = None
            if apply and needs_sheets:
                sheet_lots = publish_sheets(analysis, config, folder, context, signature, health)
            report.append({'product': product, 'rows': count, 'sheet_lots': sheet_lots,
                           'weekly_lots': {w: len(lots.get(w, [])) for w in sorted(set(frame.loc[target, 'time_period']))}})
        # Release full Panel populations between products in this isolated CLI.
        for method in ('get_raw_panel_details', 'get_modified_panel_details'):
            getattr(analysis, method).clear()
    if apply and changes:
        path = store.paths['trend']
        with publication_lock(path):
            if version != store.source_signature('trend'):
                raise ValueError('Concurrent trend publication')
            if not replace_workbook_sheets(path, changes, format_sheet=format_trend_sheet).written:
                raise OSError('Trend membership update failed')
            for product, expected in changes.items():
                actual = store.read_product(product, 'trend')['records']
                pd.testing.assert_frame_equal(expected.fillna(''), actual.fillna(''), check_dtype=False)
    return report


if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--weeks', type=int, choices=range(1, 13), default=4)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    today = date.today()
    summary = backfill(ConfigLoader.get_enabled_products(strict=True),
                       today - timedelta(days=today.weekday()), args.weeks, apply=args.apply)
    print(json.dumps(summary))
