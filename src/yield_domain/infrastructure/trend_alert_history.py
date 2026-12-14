"""Store historical Yield trend facts and their Flag on the product sheet."""
from datetime import date, timedelta
import json

import pandas as pd

from src.shared_kernel.core.alert_history import merge_alert_coverage, refresh_alert_history
from src.yield_domain.application.alert_results import (
    RESULT_COLUMNS, TREND_HISTORY_ELIGIBLE, TREND_RELEASE_KEYS, _release_keys, merge_release_controls,
)

TREND_COLUMNS = [*RESULT_COLUMNS["trend"], "is_current", "flag", TREND_HISTORY_ELIGIBLE, "lot_ids"]


def migrate_trend_history(records: pd.DataFrame, decisions: pd.DataFrame | None,
                          metadata: dict) -> tuple[pd.DataFrame, dict]:
    records, history = merge_release_controls("trend", records, decisions)
    actual_keys = pd.MultiIndex.from_frame(records[TREND_RELEASE_KEYS])
    historic_keys = pd.MultiIndex.from_frame(history[TREND_RELEASE_KEYS])
    incomplete = history.loc[~historic_keys.isin(actual_keys)].assign(**{TREND_HISTORY_ELIGIBLE: False})
    facts = records.assign(**{TREND_HISTORY_ELIGIBLE: True})
    combined = pd.concat([facts, incomplete], ignore_index=True) if len(incomplete) else facts
    return combined.reindex(columns=TREND_COLUMNS), {
        **metadata, "release_schema_version": 2, "row_count": len(combined),
        "coverage_windows": json.dumps(_period(metadata)) if "coverage_start" in metadata else json.dumps([]),
    }


def _period(metadata: dict) -> list[list[str]]:
    return [[pd.Timestamp(metadata[column]).date().isoformat()
             for column in ("coverage_start", "coverage_end")]]


def _covered_week(token: str, start: date, end: date) -> bool:
    year, week = token.split("-W", 1)
    monday = date.fromisocalendar(int(year), int(week), 1)
    return start <= monday and monday + timedelta(days=6) <= end


def update_trend_history(records: pd.DataFrame | None, metadata: dict,
                         previous: tuple[pd.DataFrame, dict] | None, *,
                         default_flag: bool = False) -> tuple[pd.DataFrame, dict]:
    history, old = previous if previous else (pd.DataFrame(columns=TREND_COLUMNS), {})
    if records is None:
        return history, {**old, **metadata, "release_schema_version": 2}
    history = _release_keys(history, "trend")
    observed = _release_keys(records, "trend").assign(**{TREND_HISTORY_ELIGIBLE: True})
    scope_changed = old.get("lot_scope") != metadata.get("lot_scope")
    if scope_changed:
        history[TREND_HISTORY_ELIGIBLE] = False
    elif not history.empty:
        start, end = (date.fromisoformat(value) for value in _period(metadata)[0])
        weekly = history["period_scope"].eq("weekly")
        covered = history.loc[weekly, "time_period"].map(lambda token: _covered_week(token, start, end))
        history.loc[covered.index[covered], TREND_HISTORY_ELIGIBLE] = False
    combined = refresh_alert_history(history, observed, TREND_RELEASE_KEYS, default_flag=default_flag)
    windows = [] if scope_changed else json.loads(old.get("coverage_windows", "[]"))
    windows.extend(_period(metadata))
    return combined.reindex(columns=TREND_COLUMNS), {
        **metadata, "release_schema_version": 2, "row_count": len(combined),
        "coverage_windows": json.dumps(merge_alert_coverage(windows)),
    }
