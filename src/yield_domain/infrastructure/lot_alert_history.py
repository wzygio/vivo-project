"""The Yield Lot workbook stores history and publication metadata on each product sheet."""
import json

import pandas as pd

from src.shared_kernel.core.alert_history import merge_alert_coverage
from src.yield_domain.core.sheet_lot.lot_alerts import merge_lot_alert_history
from src.yield_domain.application.alert_results import (
    LOT_ATTRIBUTION_COLUMNS, LOT_HISTORY_INCOMPLETE as INCOMPLETE_COLUMN,
    LOT_RELEASE_KEYS, RESULT_COLUMNS, _release_keys, merge_release_controls,
)

PUBLICATION_COLUMN = "__publication"
HISTORY_COLUMNS = [*RESULT_COLUMNS["lot"], *LOT_ATTRIBUTION_COLUMNS, "flag", INCOMPLETE_COLUMN]


def format_lot_sheet(sheet) -> None:
    """Keep the publication token on the sheet, outside the editable business columns."""
    from openpyxl.comments import Comment
    from openpyxl.styles import Font, PatternFill

    header = {cell.value: cell for cell in sheet[1]}
    if PUBLICATION_COLUMN not in header or not set(HISTORY_COLUMNS) <= header.keys():
        return
    sheet.freeze_panes = "A2"
    sheet.auto_filter.ref = f"A1:{header[INCOMPLETE_COLUMN].column_letter}{sheet.max_row}"
    sheet.column_dimensions[header[PUBLICATION_COLUMN].column_letter].hidden = True
    for name in HISTORY_COLUMNS:
        cell = header[name]
        sheet.column_dimensions[cell.column_letter].width = 24 if name == INCOMPLETE_COLUMN else 18
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="006B62" if name == "flag" else "203954")
    header["flag"].comment = Comment("仅新记录使用默认值。FALSE 放行，TRUE 屏蔽，Delete 排除。", "Yield")
    header[INCOMPLETE_COLUMN].comment = Comment("TRUE 表示明细不完整或已不在当前批次范围，仅留档。", "Yield")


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


def lot_history(payload: dict, *, default_flag: bool) -> tuple[pd.DataFrame, dict]:
    """Read a single product ledger, folding legacy decision-only keys into its history."""
    records, metadata = payload["records"], payload["metadata"]
    if metadata.get("release_schema_version") == 2:
        return records, metadata
    decisions = payload["decisions"]
    if "flag" in records and payload["controls_initialized"]:
        # The legacy decisions sheet wins on conflict. Keep inline-only flags too.
        inline = _release_keys(records, "lot")[[*LOT_RELEASE_KEYS, "flag"]]
        decisions = _release_keys(decisions, "lot")
        known = pd.MultiIndex.from_frame(decisions[LOT_RELEASE_KEYS])
        missing = ~pd.MultiIndex.from_frame(inline[LOT_RELEASE_KEYS]).isin(known)
        if missing.any():
            decisions = pd.concat([decisions, inline.loc[missing]], ignore_index=True)
    effective, history = merge_release_controls("lot", records, decisions, default_flag=default_flag)
    if effective.duplicated(LOT_RELEASE_KEYS).any():
        raise ValueError("Duplicate Yield Lot history identity")
    existing = pd.MultiIndex.from_frame(effective[LOT_RELEASE_KEYS])
    old_keys = pd.MultiIndex.from_frame(history[LOT_RELEASE_KEYS])
    historical = history.loc[~old_keys.isin(existing)].assign(**{INCOMPLETE_COLUMN: True})
    if INCOMPLETE_COLUMN not in effective:
        effective[INCOMPLETE_COLUMN] = False
    combined = pd.concat([effective, historical], ignore_index=True)
    migrated = {**metadata, "release_schema_version": 2, "row_count": len(combined)}
    if metadata.get("coverage_start") and metadata.get("coverage_end"):
        migrated["coverage_windows"] = [[pd.Timestamp(metadata[key]).date().isoformat()
                                          for key in ("coverage_start", "coverage_end")]]
    return combined.reindex(columns=HISTORY_COLUMNS), migrated


def update_lot_sheet(
    records: pd.DataFrame | None, metadata: dict, previous: tuple[pd.DataFrame, dict] | None,
    *, default_flag: bool,
) -> pd.DataFrame:
    history, old = previous if previous else (pd.DataFrame(columns=HISTORY_COLUMNS), {})
    if records is None:
        return pack_lot_sheet(history, {**old, **metadata, "release_schema_version": 2})
    scope_changed = old.get("lot_scope") != metadata.get("lot_scope")
    combined = merge_lot_alert_history(
        _release_keys(history, "lot"), _release_keys(records, "lot"),
        default_flag=default_flag, scope_changed=scope_changed,
    )
    windows = [] if scope_changed else list(old.get("coverage_windows", []))
    windows.append([metadata["coverage_start"], metadata["coverage_end"]])
    return pack_lot_sheet(combined, {
        **metadata, "release_schema_version": 2, "row_count": len(combined),
        "coverage_windows": merge_alert_coverage(windows),
    })
