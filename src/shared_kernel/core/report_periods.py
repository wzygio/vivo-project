"""Calendar boundaries for source periods and their maintained aggregates."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import pandas as pd

@dataclass(frozen=True)
class PeriodWindow:
    period_type: str
    time_label: str
    display_label: str
    start: pd.Timestamp
    end: pd.Timestamp


def period_windows(end_date: pd.Timestamp, *, week_count: int = 1) -> list[PeriodWindow]:
    end = pd.Timestamp(end_date).normalize()
    exclusive_end = end + pd.Timedelta(days=1)
    windows = [
        PeriodWindow(
            "年度",
            str(end.year),
            f"Y{end.year % 100:02d}",
            pd.Timestamp(end.year, 1, 1),
            exclusive_end,
        )
    ]
    current_quarter = (end.month - 1) // 3 + 1
    for quarter in range(1, current_quarter + 1):
        start = pd.Timestamp(end.year, (quarter - 1) * 3 + 1, 1)
        windows.append(
            PeriodWindow(
                "季度",
                f"{end.year}-Q{quarter}",
                f"Q{quarter}",
                start,
                min(start + pd.DateOffset(months=3), exclusive_end),
            )
        )
    month_start = end.replace(day=1)
    for offset in (2, 1, 0):
        start = month_start - pd.DateOffset(months=offset)
        windows.append(
            PeriodWindow(
                "月度",
                f"{start.year}-{start.month:02d}",
                f"M{start.month}",
                start,
                min(start + pd.DateOffset(months=1), exclusive_end),
            )
        )
    week_start = end - pd.Timedelta(days=end.weekday())
    for offset in reversed(range(week_count)):
        start = week_start - pd.Timedelta(weeks=offset)
        iso = start.isocalendar()
        windows.append(
            PeriodWindow(
                "周度",
                f"{iso.year}-W{iso.week:02d}",
                f"W{iso.week}",
                start,
                min(start + pd.Timedelta(weeks=1), exclusive_end),
            )
        )
    return windows


def current_period_windows(end_date: pd.Timestamp) -> tuple[PeriodWindow, ...]:
    """Return only the four open periods affected by ``end_date``."""
    windows = period_windows(end_date)
    return (
        windows[0],
        next(window for window in reversed(windows) if window.period_type == "季度"),
        next(window for window in reversed(windows) if window.period_type == "月度"),
        windows[-1],
    )


def inclusive_date_window(
    start_date: str, end_date: str
) -> tuple[pd.Timestamp, pd.Timestamp]:
    start = pd.to_datetime(start_date, errors="raise").normalize()
    end = pd.to_datetime(end_date, errors="raise").normalize() + pd.Timedelta(days=1)
    if start >= end:
        raise ValueError("start_date must not be after end_date")
    return start, end

PeriodExclusion = tuple[tuple[str, ...], str, str]


def exclude_period_records(
    records: pd.DataFrame, exclusion: PeriodExclusion | None,
    *, as_of: pd.Timestamp,
    period_type_column: str = "period_type",
    period_label_column: str = "period_label",
    factory_column: str = "factory",
) -> pd.DataFrame:
    """Omit maintained aggregates that cannot separate excluded facts; never rewrite them."""
    if exclusion is None or not exclusion[0] or records.empty:
        return records.copy()
    required = {factory_column, period_type_column, period_label_column}
    if missing := required - set(records.columns):
        raise ValueError(f"Inline period exclusion requires columns: {sorted(missing)}")
    factories, start_date, end_date = exclusion
    excluded_factories = {name.strip().upper() for name in factories}
    start, end = pd.Timestamp(start_date), pd.Timestamp(end_date)
    if start > end:
        raise ValueError("Inline date exclusion start_date must not exceed end_date")
    excluded: list[bool] = []
    for _, row in records.iterrows():
        factory_key = str(row[factory_column]).strip().upper()
        if factory_key != "ALL" and not excluded_factories.intersection(
            name.strip() for name in factory_key.split(",")
        ):
            excluded.append(False)
            continue
        period_start, period_end = _period_dates(
            str(row[period_type_column]), str(row[period_label_column]),
        )
        period_end = min(period_end, pd.Timestamp(as_of).normalize())
        excluded.append(period_start <= period_end and period_start <= end and period_end >= start)
    return records.loc[[not value for value in excluded]].copy()


def _period_dates(kind: str, label: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    if kind in {"year", "年度"}:
        year = int(label)
        return pd.Timestamp(year, 1, 1), pd.Timestamp(year, 12, 31)
    if kind in {"quarter", "季度"}:
        year, quarter = label.split("-Q")
        start = pd.Timestamp(int(year), (int(quarter) - 1) * 3 + 1, 1)
        return start, start + pd.DateOffset(months=3) - pd.Timedelta(days=1)
    if kind in {"month", "月度"}:
        period = pd.Period(label, freq="M")
        return period.start_time, period.end_time.normalize()
    if kind in {"week", "周度"}:
        year, week = label.split("-W")
        start = pd.Timestamp(date.fromisocalendar(int(year), int(week), 1))
        return start, start + pd.Timedelta(days=6)
    if kind in {"day", "日度", "天度"}:
        day = pd.Timestamp(label).normalize()
        return day, day
    raise ValueError(f"Unsupported Inline period type: {kind}")
