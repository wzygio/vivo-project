"""Store historical Yield trend facts and their Flag on the product sheet."""
from datetime import date, timedelta
import json

import pandas as pd

from src.shared_kernel.core.alert_history import merge_alert_coverage, refresh_alert_history
from src.yield_domain.application.alert_results import (
    RESULT_COLUMNS, TREND_HISTORY_ELIGIBLE, TREND_RELEASE_KEYS, _release_keys, merge_release_controls,
)

TREND_COLUMNS = [
    *RESULT_COLUMNS["trend"][:4], TREND_HISTORY_ELIGIBLE, "flag",
    *RESULT_COLUMNS["trend"][4:], "is_current", "lot_ids",
]


def trend_sheet(frame: pd.DataFrame) -> pd.DataFrame:
    """Restore the ledger order after a decision merge without losing extra fields."""
    columns = [name for name in TREND_COLUMNS if name in frame]
    columns.extend(name for name in frame if name not in columns)
    ordered = frame.loc[:, columns]
    return ordered.astype(object).where(ordered.notna(), None)


def format_trend_sheet(sheet) -> None:
    """Highlight row-level weekly candidates without storing a second decision."""
    from openpyxl.comments import Comment
    from openpyxl.formatting.rule import FormulaRule
    from openpyxl.styles import Font, PatternFill

    header = {cell.value: cell for cell in sheet[1]}
    if not {TREND_HISTORY_ELIGIBLE, "flag", "period_scope", "time_period"} <= header.keys():
        return
    sheet.freeze_panes = "A2"
    sheet.auto_filter.ref = sheet.dimensions
    widths = {"level": 12, "defect_group": 20, "defect_desc": 24, "time_period": 17,
              TREND_HISTORY_ELIGIBLE: 24, "flag": 13, "curr_rate": 16, "prev_rate": 16,
              "rules": 28, "period_scope": 18, "is_current": 16, "lot_ids": 32}
    for name, cell in header.items():
        if name in widths:
            sheet.column_dimensions[cell.column_letter].width = widths[name]
            cell.font = Font(bold=True, color="FFFFFF")
            color = "006B62" if name in (TREND_HISTORY_ELIGIBLE, "flag") else "203954"
            cell.fill = PatternFill("solid", fgColor=color)
    eligible = header[TREND_HISTORY_ELIGIBLE]
    flag = header["flag"]
    eligible.comment = Comment("系统判定。TRUE 表示有效，FALSE 表示仅留档。请勿手工修改。", "Yield")
    flag.comment = Comment("人工决定。FALSE 放行，TRUE 屏蔽，Delete 排除。绿色表示满足行级放行条件，"
                           "实际返回还受查询周期和公开范围限制。", "Yield")
    if sheet.max_row < 2:
        return
    # Use absolute columns and relative rows so Excel refreshes the highlight on edits.
    e, f = f"${eligible.column_letter}2", f"${flag.column_letter}2"
    scope = header["period_scope"].column_letter
    released = ",".join(f'TRIM({f}&"")="{v}"' for v in ("false", "0", "0.0", "n", "no"))
    formula = (f'AND(${scope}2="weekly",OR({e}=TRUE,{e}=1),NOT(ISBLANK({f})),'
               f'OR({f}=FALSE,{released}))')
    first, last = sorted([eligible.column_letter, flag.column_letter])
    sheet.conditional_formatting.add(
        f"{first}2:{last}{sheet.max_row}",
        FormulaRule(formula=[formula], fill=PatternFill("solid", fgColor="C6EFCE", bgColor="C6EFCE"),
                    font=Font(bold=True, color="006100")),
    )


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
