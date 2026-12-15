"""Historical visibility and legacy latest-week updates for capability workbooks."""
from __future__ import annotations

import math
from collections.abc import Iterable

import pandas as pd

from src.alert_domain.core.capability.capability_trend import week_owner_month
from src.alert_domain.core.capability.cpk_summary import capability_summary_columns
from src.shared_kernel.core.capability_facts import CPK_KEY_COLUMNS
from src.shared_kernel.core.report_periods import PeriodExclusion, exclude_period_records, period_windows


def released_capability_mask(rows: pd.DataFrame, metric: str) -> pd.Series:
    """Only the source can decide whether a released project still fails its metric."""
    if "status" not in rows:
        raise ValueError(f"Missing normalized {metric.upper()} decision status")
    flags = rows["flag"].astype("string").str.strip().str.lower()
    return flags.isin(["false", "0", "0.0"]) & rows["status"].eq("预警")


def public_capability_history(records: pd.DataFrame, ledger: pd.DataFrame, metric: str) -> pd.DataFrame:
    """Apply decisions to display counts while preserving the maintained denominator."""
    if records.empty or ledger.empty or "flag" not in ledger:
        return records
    weeks = ledger.loc[ledger["period_type"].eq("week")].drop_duplicates(CPK_KEY_COLUMNS)
    if weeks.empty:
        return records
    weeks = weeks.copy()
    values = weeks.get(f"{metric}_corrected", weeks.get(metric, pd.Series(index=weeks.index, dtype=float)))
    weeks["hidden"] = weeks["flag"].astype(str).str.strip().str.lower().eq("delete") & pd.to_numeric(values, errors="coerce").notna()
    weeks["released"] = released_capability_mask(weeks, metric)
    counts = weeks.groupby(["prod_code", "period_label"])[["hidden", "released"]].sum()
    previous_warnings = records.loc[records["周期类型"].eq("周度")].set_index(["产品", "时间标签"])["预警项目数"]
    changes: dict[tuple[str, str, str], tuple[int, int]] = {}
    for (product, week), (hidden, released) in counts.iterrows():
        if not hidden:
            continue
        previous = previous_warnings.get((product, week))
        adjustment = int(released) - int(previous) if pd.notna(previous) else 0
        month = week_owner_month(week)
        year = month[:4]
        quarter = (int(month[-2:]) - 1) // 3 + 1
        for kind, label in (("周度", week), ("月度", month), ("季度", f"{year}-Q{quarter}"), ("年度", year)):
            key = (product, kind, label)
            prior_hidden, prior_adjustment = changes.get(key, (0, 0))
            changes[key] = (prior_hidden + int(hidden), prior_adjustment + adjustment)
    result = records.copy()
    total_col, rate_col = capability_summary_columns(metric)[6:8]
    for index, row in result.iterrows():
        change = changes.get((row["产品"], row["周期类型"], row["时间标签"]))
        if change is None or pd.isna(row[total_col]) or pd.isna(row["预警项目数"]):
            continue
        hidden, adjustment = change
        total = max(0, int(row[total_col]) - hidden)
        warnings = min(total, max(0, int(row["预警项目数"]) + adjustment))
        result.loc[index, [total_col, "达标项目数", "预警项目数", rate_col]] = [
            total, total - warnings, warnings, (total - warnings) / total if total else 1.0,
        ]
    return result


def _complete_cpk_baselines(
    records: pd.DataFrame, *, products: Iterable[str], factory_key: str,
    as_of: pd.Timestamp,
    metric: str = "cpk",
) -> tuple[pd.DataFrame, list[pd.Series]]:
    """Complete the displayed calendar without deriving totals from anomaly rows."""
    columns = capability_summary_columns(metric)
    existing = {
        (row["产品"], row["周期类型"], row["时间标签"]): row
        for _, row in records.loc[
            records["监控类型"].eq("SPC") & records["厂别"].eq(factory_key)
        ].iterrows()
    }
    rows, missing = [], []
    for product in products:
        for window in period_windows(as_of, week_count=4):
            key = (product, window.period_type, window.time_label)
            if key in existing:
                row = existing[key].copy()
            else:
                row = pd.Series({
                    "产品": product, "监控类型": "SPC", "厂别": factory_key,
                    "周期类型": window.period_type, "时间标签": window.time_label,
                    "显示标签": window.display_label,
                    **dict.fromkeys(columns[6:], 0),
                })
                missing.append(row)
            rows.append(row)
    return pd.DataFrame(rows, columns=columns), missing


def plan_latest_cpk(
    records: pd.DataFrame, detail: pd.DataFrame, *, products: Iterable[str],
    factories: Iterable[str], factory_key: str, as_of: pd.Timestamp,
    date_exclusion: PeriodExclusion | None = None,
    metric: str = "cpk",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    columns = capability_summary_columns(metric)
    products, factories = tuple(dict.fromkeys(products)), tuple(factories)
    previous = as_of.normalize() - pd.Timedelta(days=as_of.weekday() + 7)
    iso = previous.isocalendar()
    label = f"{iso.year}-W{iso.week:02d}"
    completed, updates = _complete_cpk_baselines(
        records, products=products, factory_key=factory_key, as_of=as_of, metric=metric,
    )
    statuses = []
    for product in products:
        status = {"product": product, "period": label, "source": "preserved", "message": ""}
        baseline = completed.loc[
            completed["产品"].eq(product) & completed["周期类型"].eq("周度")
            & completed["时间标签"].eq(label)
        ]
        if exclude_period_records(
            baseline, date_exclusion, as_of=as_of, factory_column="厂别",
            period_type_column="周期类型", period_label_column="时间标签",
        ).empty:
            row = baseline.iloc[0].copy()
            row[columns[6:]] = 0
            updates = [item for item in updates if not (
                item["产品"] == product and item["时间标签"] == label
                and item["周期类型"] == "周度"
            )]
            updates.append(row)
            status.update(source="excluded", message="最新完整周命中日期排除规则，汇总值置零")
        else:
            rows = detail.loc[
                detail["prod_code"].eq(product) & detail["factory"].isin(factories)
                & detail["period_type"].eq("week") & detail["period_label"].eq(label)
            ] if not detail.empty else detail
            row = baseline.iloc[0].copy()
            total = row[columns[6]]
            if rows.empty:
                status["message"] = "缺少对应周期明细，保留维护值或补零基线"
            elif rows["status"].eq("无法判定").any():
                status["message"] = f"未修饰项目缺少有效 {metric.upper()}，保留维护值"
            elif pd.isna(total) or not math.isfinite(float(total)) or total <= 0 or int(total) != total:
                status["message"] = "总项目数无效或为零，保留维护值或补零基线"
            else:
                alerts = int(rows.loc[rows["status"].eq("预警")].drop_duplicates(CPK_KEY_COLUMNS).shape[0])
                if alerts > total:
                    raise ValueError(f"{product} {label} {metric.upper()} 预警项目数超过汇总总项目数")
                row["预警项目数"] = alerts
                row["达标项目数"] = int(total) - alerts
                row[columns[7]] = (int(total) - alerts) / int(total)
                updates.append(row)
                status["source"] = "excel"
        statuses.append(status)
    return pd.DataFrame(updates, columns=columns), pd.DataFrame(statuses)
