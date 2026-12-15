"""Calendar-period CPK/CPM summary and persistent workbook schema."""
from __future__ import annotations

from collections.abc import Iterable, Iterator

import pandas as pd

from src.shared_kernel.core.report_periods import current_period_windows, period_windows

CPK_SUMMARY_COLUMNS = [
    "产品", "监控类型", "厂别", "周期类型", "时间标签", "显示标签",
    "CPK总项目数", "Cpk≥1.33达标率", "达标项目数", "预警项目数",
]
CPK_SUMMARY_KEYS = CPK_SUMMARY_COLUMNS[:5]


def capability_summary_columns(metric: str = "cpk") -> list[str]:
    if metric not in {"cpk", "cpm"}:
        raise ValueError(f"Unsupported capability metric: {metric}")
    return [column.replace("CPK", metric.upper()).replace("Cpk", metric.capitalize())
            for column in CPK_SUMMARY_COLUMNS]


def normalize_cpk_records(frame: pd.DataFrame, *, metric: str = "cpk") -> pd.DataFrame:
    """Upgrade legacy rates without inventing rounded historical project counts."""
    columns = capability_summary_columns(metric)
    name, total_column, rate_column = metric.upper(), columns[6], columns[7]
    if frame.empty:
        return pd.DataFrame(columns=columns)
    result = frame.copy()
    required = {"产品", "周期类型", "时间标签", "显示标签", total_column, rate_column}
    missing = required - set(result.columns)
    if missing:
        raise ValueError(f"{name} 汇总缺少列: {sorted(missing)}")
    for column, default in (("监控类型", "SPC"), ("厂别", "ALL")):
        if column not in result:
            result[column] = default
    for column in ("达标项目数", "预警项目数"):
        if column not in result:
            result[column] = pd.NA
    for column in columns[:6]:
        result[column] = result[column].fillna("").astype(str).str.strip()
    if result[CPK_SUMMARY_KEYS].eq("").any().any():
        raise ValueError(f"{name} 汇总业务键不得为空")
    if result.duplicated(CPK_SUMMARY_KEYS).any():
        raise ValueError(f"{name} 汇总存在重复业务键")
    for column in columns[6:]:
        dtype = "Float64" if column == rate_column else "Int64"
        numeric = pd.to_numeric(result[column], errors="coerce")
        if dtype == "Int64":
            present = numeric.dropna()
            if (present.isin([float("inf"), float("-inf")]) | present.mod(1).ne(0)).any():
                raise ValueError(f"{name} 汇总 {column} 必须为有限整数")
        result[column] = numeric.astype(dtype)
    return result[columns].reset_index(drop=True)


def build_current_cpk_records(
    detail: pd.DataFrame, *, products: Iterable[str], factory_key: str, threshold: float,
    end_date: pd.Timestamp,
) -> pd.DataFrame:
    records = []
    for product in dict.fromkeys(products):
        for window in current_period_windows(end_date):
            rows = detail[detail["prod_code"].eq(product)
                          & detail["period_label"].eq(window.time_label)]
            values = pd.to_numeric(rows["cpk"], errors="coerce").dropna()
            passed = int(values.ge(threshold).sum())
            total = len(values)
            records.append({
                "产品": product, "监控类型": "SPC", "厂别": factory_key,
                "周期类型": window.period_type, "时间标签": window.time_label,
                "显示标签": window.display_label, "CPK总项目数": total,
                "Cpk≥1.33达标率": passed / total if total else float("nan"),
                "达标项目数": passed, "预警项目数": total - passed,
            })
    return pd.DataFrame(records, columns=CPK_SUMMARY_COLUMNS)


def _capability_periods(
    records: pd.DataFrame, end_date: pd.Timestamp, week_count: int, total: str, expected: set[str],
) -> Iterator[tuple[str, str, set[str]]]:
    """Keep the annual table column and all monitored months, followed by recent weeks."""
    windows = period_windows(end_date, week_count=week_count)
    year = windows[0]
    yield year.time_label, year.display_label, expected

    end_month = end_date.strftime("%Y-%m")
    months = records.loc[records["周期类型"].eq("月度") & records["时间标签"].le(end_month)]
    if not months.empty:
        # Historical sheets may have leading zero placeholders. Preserve genuine zero-only histories.
        monitored = months.loc[months[total].gt(0), "时间标签"]
        first = (monitored if not monitored.empty else months["时间标签"]).min()
        starts = months.groupby("产品")["时间标签"].min().to_dict()
        multiple_years = first[:4] != end_month[:4]
        for month in pd.period_range(first, end_month, freq="M"):
            label = str(month)
            display = f"M{month.month} ({month.year})" if multiple_years else f"M{month.month}"
            # Products that started later do not invalidate earlier months. Keep gaps after start.
            active = {product for product in expected if starts.get(product, label) <= label}
            yield label, display, active

    for window in windows:
        if window.period_type == "周度":
            yield window.time_label, window.display_label, expected


def build_cpk_summary_from_records(
    records: pd.DataFrame, *, end_date: pd.Timestamp,
    expected_products: Iterable[str] = (),
    week_count: int = 1,
    metric: str = "cpk",
) -> pd.DataFrame:
    columns = capability_summary_columns(metric)
    rows_order = [columns[6], "达标项目数", "预警项目数", columns[7]]
    result: dict[str, list[object]] = {"指标": rows_order}
    expected = set(expected_products)
    for label, display, active in _capability_periods(records, end_date, week_count, columns[6], expected):
        rows = records[records["时间标签"].eq(label)]
        complete = not rows.empty and (not expected or set(rows["产品"]) == active)
        values: list[object] = []
        for column in rows_order[:3]:
            numeric = pd.to_numeric(rows[column], errors="coerce")
            values.append(int(numeric.sum()) if complete and numeric.notna().all() else "—")
        counts = pd.to_numeric(rows[columns[6]], errors="coerce")
        rates = pd.to_numeric(rows[columns[7]], errors="coerce")
        valid = complete and counts.notna().all() and rates[counts.gt(0)].notna().all()
        if valid and counts.sum() > 0:
            rate = f"{(counts * rates).sum() / counts.sum():.2%}"
        elif valid and counts.eq(0).all() and rates.notna().all():
            rate = "100.00%"
        else:
            rate = "—"
        values.append(rate)
        result[display] = values
    return pd.DataFrame(result)
