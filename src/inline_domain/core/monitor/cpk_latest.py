"""Validate the SPC ledger and select released projects from complete weeks."""
from __future__ import annotations

from datetime import date, timedelta
import re

import pandas as pd

from src.inline_domain.core.shared.date_exclusion import InlineDateExclusion, exclude_inline_period_records
from src.inline_domain.core.spc.cpk_decoration import (
    CAPABILITY_ALERT_MIN_SPAN_HOURS, CAPABILITY_ALERT_THRESHOLD as CPK_THRESHOLD,
    CPK_KEY_COLUMNS, capability_alert_span_mask, capability_corrected_column,
)


def normalize_latest_cpk(
    frame: pd.DataFrame, product: str, *, metric: str = "cpk",
    min_span_hours: float = CAPABILITY_ALERT_MIN_SPAN_HOURS,
) -> pd.DataFrame:
    name, value_column = metric.upper(), capability_corrected_column(metric)
    required = [*CPK_KEY_COLUMNS, value_column, "flag"]
    result = frame.replace(r"^\s*$", pd.NA, regex=True).dropna(how="all").copy()
    # Excel may pre-fill replacement values on otherwise unused worksheet rows.
    if set(required).issubset(result.columns):
        result = result.dropna(how="all", subset=required)
    if result.empty:
        return pd.DataFrame(columns=[*required, metric, "status"])
    if missing := set(required) - set(result.columns):
        raise ValueError(f"{product} {name} 明细缺少列: {sorted(missing)}")
    for column in CPK_KEY_COLUMNS:
        result[column] = result[column].astype("string").str.strip()
        if result[column].isna().any() or result[column].eq("").any():
            raise ValueError(f"{product} {name} 明细业务键为空: {column}")
    if not result["prod_code"].eq(product).all():
        raise ValueError(f"{product} {name} 明细混入其他产品")
    flags = result["flag"].astype("string").str.strip().str.lower().fillna("")
    if not flags.isin(["false", "0", "0.0", "true", "ture", "1", "1.0", "delete", ""]).all():
        raise ValueError(f"{product} {name} 明细 flag 无效")
    result["flag"] = flags.replace({"0": "false", "0.0": "false", "1": "true", "1.0": "true", "ture": "true"})
    result[metric] = pd.to_numeric(result[value_column], errors="coerce")
    for _, group in result.groupby(CPK_KEY_COLUMNS, dropna=False):
        if len(group[[metric, "flag"]].drop_duplicates()) > 1:
            raise ValueError(f"{product} {name} 明细重复项目存在冲突")
    result = result.drop_duplicates(CPK_KEY_COLUMNS).reset_index(drop=True)
    alert = result["flag"].isin(["false", "0", "0.0"]) & result[metric].lt(CPK_THRESHOLD)
    insufficient_span = alert & result["period_type"].eq("week") & ~capability_alert_span_mask(result, min_span_hours)
    alert &= ~insufficient_span
    result["status"] = alert.map({True: "预警", False: "已修饰或达标"})
    result.loc[insufficient_span, "status"] = "数据跨度不足"
    unknown = result["flag"].isin(["false", "0", "0.0"]) & result[metric].isna()
    result.loc[unknown, "status"] = "无法判定"
    return result


def released_capability_mask(rows: pd.DataFrame, metric: str) -> pd.Series:
    flags = rows["flag"].astype("string").str.strip().str.lower()
    eligible = (rows["status"].eq("预警") if "status" in rows else
                pd.to_numeric(rows[f"{metric}_corrected"], errors="coerce").lt(CPK_THRESHOLD))
    return flags.isin(["false", "0", "0.0"]) & eligible


def capability_week_window(
    reference_date: date, *, start_date: str | date | None = None,
    end_date: str | date | None = None,
) -> tuple[date, date] | None:
    """Return full, already closed ISO weeks whose Sunday falls in the inclusive range."""
    reference = pd.Timestamp(reference_date).date()
    monday = reference - timedelta(days=reference.weekday())
    start = pd.Timestamp(start_date).date() if start_date is not None else monday - timedelta(days=7)
    end = pd.Timestamp(end_date).date() if end_date is not None else monday - timedelta(days=1)
    if start > end:
        raise ValueError("Invalid capability date range")
    end = min(end, monday - timedelta(days=1))
    if start > end:
        return None
    last_sunday = end.toordinal() - (end.weekday() + 1) % 7
    if last_sunday < start.toordinal():
        return None
    return start - timedelta(days=start.weekday()), date.fromordinal(last_sunday)


def capability_period_records(
    detail: pd.DataFrame | None, reference_date: date, *,
    start_date: str | date | None = None, end_date: str | date | None = None,
) -> pd.DataFrame:
    """Keep complete weekly records and add calendar bounds without replacing data spans."""
    frame = detail.copy() if detail is not None else pd.DataFrame()
    for column in ("calendar_start", "calendar_end"):
        frame[column] = pd.Series(index=frame.index, dtype=object)
    window = capability_week_window(reference_date, start_date=start_date, end_date=end_date)
    if window is None or frame.empty:
        return frame.iloc[:0].copy()
    if {"period_type", "period_label"} - set(frame.columns):
        raise ValueError("Capability period identity unavailable")
    frame = frame.loc[frame["period_type"].eq("week")].copy()
    starts = {}
    for label in frame["period_label"].unique():
        if not isinstance(label, str) or not re.fullmatch(r"[0-9]{4}-W[0-9]{2}", label):
            raise ValueError("Invalid capability ISO week")
        year, week = label.split("-W")
        starts[label] = date.fromisocalendar(int(year), int(week), 1)
    frame["calendar_start"] = frame["period_label"].map(starts)
    frame["calendar_end"] = frame["calendar_start"].map(lambda start: start + timedelta(days=6))
    start, end = window
    return frame.loc[frame["calendar_start"].ge(start) & frame["calendar_end"].le(end)].reset_index(drop=True)


def select_capability_alert_records(
    detail: pd.DataFrame | None, reference_date: date, *, metric: str = "cpk",
    date_exclusion: InlineDateExclusion | None = None,
    min_span_hours: float = CAPABILITY_ALERT_MIN_SPAN_HOURS,
    start_date: str | date | None = None, end_date: str | date | None = None,
) -> pd.DataFrame:
    """Select full saved alert records using the shared status, span and period policy."""
    capability_corrected_column(metric)
    required = {"factory", "step_id", "param_name", "period_label", metric, "period_type", "status"}
    if detail is None or detail.empty or not required.issubset(detail.columns):
        return pd.DataFrame(columns=[*(detail.columns if detail is not None else sorted(required)),
                                     "calendar_start", "calendar_end"])
    frame = capability_period_records(detail, reference_date, start_date=start_date, end_date=end_date)
    frame = exclude_inline_period_records(frame, date_exclusion, as_of=pd.Timestamp(reference_date))
    mask = frame["status"].eq("预警") & capability_alert_span_mask(frame, min_span_hours)
    return frame.loc[mask].reset_index(drop=True)


def latest_capability_alerts(
    detail: pd.DataFrame | None, reference_date: date, *, metric: str = "cpk",
    date_exclusion: InlineDateExclusion | None = None,
    min_span_hours: float = CAPABILITY_ALERT_MIN_SPAN_HOURS,
) -> pd.DataFrame:
    """Retain the report's five-column previous-complete-week projection."""
    columns = ["factory", "step_id", "param_name", "period_label", metric]
    return select_capability_alert_records(
        detail, reference_date, metric=metric, date_exclusion=date_exclusion,
        min_span_hours=min_span_hours,
    ).reindex(columns=columns)
