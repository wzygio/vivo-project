"""The Yield Lot workbook stores history and publication metadata on each product sheet."""
import json

import pandas as pd

from src.shared_kernel.core.alert_history import merge_alert_coverage, refresh_alert_history
from src.yield_domain.application.alert_results import (
    LOT_ATTRIBUTION_COLUMNS, LOT_HISTORY_INCOMPLETE as INCOMPLETE_COLUMN,
    LOT_RELEASE_KEYS, RESULT_COLUMNS, _release_keys, merge_release_controls,
)

PUBLICATION_COLUMN = "__publication"
HISTORY_COLUMNS = [*RESULT_COLUMNS["lot"], *LOT_ATTRIBUTION_COLUMNS, "flag", INCOMPLETE_COLUMN]


def unpack_lot_sheet(sheet: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    encoded = sheet[PUBLICATION_COLUMN].dropna()
    if len(encoded) != 1:
        raise ValueError("Invalid Yield Lot publication metadata")
    metadata = json.loads(encoded.iloc[0])
    records = sheet.drop(columns=PUBLICATION_COLUMN)
    records = records.loc[~records.isna().all(axis=1)].reset_index(drop=True)
    if set(HISTORY_COLUMNS) - set(records):
        raise ValueError("Missing Yield release controls or history columns")
    if _release_keys(records, "lot").duplicated(LOT_RELEASE_KEYS).any():
        raise ValueError("Duplicate Yield Lot history identity")
    return records, metadata


def pack_lot_sheet(records: pd.DataFrame, metadata: dict) -> pd.DataFrame:
    frame = records.reindex(columns=HISTORY_COLUMNS).reset_index(drop=True)
    frame[PUBLICATION_COLUMN] = None
    frame.loc[0, PUBLICATION_COLUMN] = json.dumps(metadata, ensure_ascii=False, default=str)
    return frame.astype(object).where(frame.notna(), None)


def migrate_lot_sheet(records: pd.DataFrame, decisions: pd.DataFrame | None, metadata: dict) -> pd.DataFrame:
    effective, history = merge_release_controls("lot", records, decisions)
    existing = pd.MultiIndex.from_frame(effective[LOT_RELEASE_KEYS])
    old_keys = pd.MultiIndex.from_frame(history[LOT_RELEASE_KEYS])
    historical = history.loc[~old_keys.isin(existing)].assign(**{INCOMPLETE_COLUMN: True})
    combined = pd.concat(
        [effective.assign(**{INCOMPLETE_COLUMN: False}), historical], ignore_index=True,
    )
    migrated = {**metadata, "release_schema_version": 2, "row_count": len(combined)}
    if metadata.get("coverage_start") and metadata.get("coverage_end"):
        migrated["coverage_windows"] = [[pd.Timestamp(metadata[key]).date().isoformat()
                                          for key in ("coverage_start", "coverage_end")]]
    return pack_lot_sheet(combined, migrated)


def update_lot_sheet(
    records: pd.DataFrame | None, metadata: dict, previous: tuple[pd.DataFrame, dict] | None,
    *, default_flag: bool = True,
) -> pd.DataFrame:
    history, old = previous if previous else (pd.DataFrame(columns=HISTORY_COLUMNS), {})
    if records is None:
        return pack_lot_sheet(history, {**old, **metadata, "release_schema_version": 2})
    observations = _release_keys(records, "lot").assign(**{INCOMPLETE_COLUMN: False})
    observations = observations.drop_duplicates(LOT_RELEASE_KEYS, keep="last")
    preserved = _release_keys(history, "lot")
    scope_changed = old.get("lot_scope") != metadata.get("lot_scope")
    if scope_changed:
        preserved[INCOMPLETE_COLUMN] = True
    combined = refresh_alert_history(preserved, observations, LOT_RELEASE_KEYS, default_flag=default_flag)
    windows = [] if scope_changed else list(old.get("coverage_windows", []))
    windows.append([metadata["coverage_start"], metadata["coverage_end"]])
    return pack_lot_sheet(combined, {
        **metadata, "release_schema_version": 2, "row_count": len(combined),
        "coverage_windows": merge_alert_coverage(windows),
    })
