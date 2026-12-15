"""Deduplicate SPC projects within each month, then sum months per product and year."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import json

import pandas as pd

from src.alert_domain.core.capability.capability_trend import (
    _replace_rows, _week_sunday, normalize_capability_history, week_owner_month,
)
from src.alert_domain.core.capability.latest import released_capability_mask
from src.alert_domain.core.capability.cpk_summary import capability_summary_columns

Project = tuple[str, str, str]  # factory, station, parameter, scoped by product and metric
EXACT = "参数去重"
ESTIMATE = "估算（最大周）"
MINIMUM = "估算（已知项目下限）"
BASELINE = "历史原值（无周明细）"


@dataclass(frozen=True)
class Population:
    total: int
    projects: frozenset[Project]
    alerts: frozenset[Project]
    method: str


def encode_projects(keys: tuple[Project, ...]) -> str:
    """One JSON array per week. An explicit [] distinguishes zero from unavailable."""
    if any(len(key) != 3 or any(not isinstance(v, str) or not v.strip() for v in key) for key in keys):
        raise ValueError("Invalid weekly project key")
    encoded = json.dumps(sorted(keys), ensure_ascii=False, separators=(",", ":"))
    if len(encoded.encode("utf-16-le")) > 2 * 32767:
        raise ValueError("Weekly project list exceeds the Excel cell limit")
    return encoded


def _members(value: str, total: int) -> frozenset[Project]:
    data = json.loads(value)
    if not isinstance(data, list) or any(not isinstance(key, list) for key in data):
        raise ValueError("Malformed weekly project list")
    encode_projects(data)
    keys = frozenset(tuple(key) for key in data)
    if len(keys) != total or len(data) != total:
        raise ValueError("Weekly project count does not match the saved keys")
    return keys


def _decisions(ledger: pd.DataFrame, metric: str, public: bool):
    alerts, hidden = defaultdict(set), defaultdict(set)
    if ledger.empty:
        return alerts, hidden
    weeks = ledger.loc[ledger["period_type"].eq("week")].copy()
    weeks["released"] = released_capability_mask(weeks, metric)
    corrected = weeks.get(f"{metric}_corrected", weeks.get(metric, pd.Series(index=weeks.index, dtype=float)))
    weeks["hidden"] = (public & weeks["flag"].astype(str).str.strip().str.lower().eq("delete")
                       & pd.to_numeric(corrected, errors="coerce").notna())
    for row in weeks.itertuples(index=False):
        key = (row.prod_code, row.period_label)
        project = (row.factory, row.step_id, row.param_name)
        if row.released:
            alerts[key].add(project)
        elif row.hidden:
            hidden[key].add(project)
    return alerts, hidden


def _week(row: dict, count: int, alerts: frozenset[Project], hidden: set[Project]) -> Population:
    encoded = row.get("周度参数")
    if pd.notna(encoded):
        keys = _members(encoded, count) - hidden
        if not alerts <= keys:
            raise ValueError(f"Alert outside monitored population: {row['产品']}/{row['时间标签']}")
        return Population(len(keys), keys, alerts, EXACT)
    if row.get("统计口径", "") == EXACT:
        raise ValueError("Missing saved project list for an exact week")
    floor = row.get("统计口径", "") == MINIMUM
    estimate = 0 if floor else max(0, count - len(hidden))
    method = MINIMUM if floor or len(alerts) > estimate else "历史周数"
    return Population(max(estimate, len(alerts)), alerts, alerts, method)


def _combine(children: list[Population]) -> Population:
    keys = frozenset().union(*(child.projects for child in children))
    alerts = frozenset().union(*(child.alerts for child in children))
    if all(child.method == EXACT for child in children):
        return Population(len(keys), keys, alerts, EXACT)
    peak = max(child.total for child in children)
    method = MINIMUM if len(keys) > peak or all(child.method == MINIMUM for child in children) else ESTIMATE
    return Population(max(peak, len(keys)), keys, alerts, method)


def annual_from_months(history: pd.DataFrame, *, metric: str, as_of: object) -> pd.DataFrame:
    """Count a project once per monitored month, including months outside the chart window."""
    total, rate = capability_summary_columns(metric)[6:8]
    scope = history["监控类型"].eq("SPC") & history["厂别"].eq("ALL")
    months = history.loc[scope & history["周期类型"].eq("月度")
                         & history["时间标签"].le(pd.Timestamp(as_of).strftime("%Y-%m"))]
    years = []
    for (product, year), rows in months.groupby(["产品", months["时间标签"].str[:4]]):
        count = int(rows[total].sum())
        passed = int(rows["达标项目数"].sum())
        exact = "统计口径" in rows and rows["统计口径"].fillna("").eq(EXACT).all()
        years.append({"产品": product, "监控类型": "SPC", "厂别": "ALL",
                      "周期类型": "年度", "时间标签": year, total: count,
                      "达标项目数": passed, "预警项目数": int(rows["预警项目数"].sum()),
                      rate: passed / count if count else 1.0,
                      "统计口径": "月度累加" if exact else "月度累加（含估算）"})
    retained = history.loc[~(scope & history["周期类型"].eq("季度"))]
    return normalize_capability_history(_replace_rows(retained, pd.DataFrame(years)), metric=metric)


def project_rollup(history: pd.DataFrame, ledger: pd.DataFrame, *, metric: str, as_of: object,
                   public: bool = False) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Merge closed weeks within each month and sum the resulting monthly counts."""
    today = pd.Timestamp(as_of).date()
    total, rate = capability_summary_columns(metric)[6:8]
    alerts, hidden = _decisions(ledger, metric, public)
    month = today.strftime("%Y-%m")
    updates, details = [], []
    scoped = history.loc[history["监控类型"].eq("SPC") & history["厂别"].eq("ALL")]
    for product, rows in scoped.groupby("产品"):
        groups = defaultdict(list)
        for row in rows.loc[rows["周期类型"].eq("周度")].to_dict("records"):
            label = row["时间标签"]
            if _week_sunday(label) >= today:
                continue
            key = product, label
            if pd.isna(row.get("统计口径")):
                row["统计口径"] = ""
            population = _week(row, int(row[total]), frozenset(alerts[key]), hidden[key])
            owner = week_owner_month(label)
            groups[owner].append(population)
            if public:
                for factory, station, name in sorted(population.projects):
                    status = "预警" if (factory, station, name) in alerts[key] else "达标"
                    details.append((product, label, owner, factory, station, name, status))
            updates.append({**row, **_values(population, total, rate)})
        for label, children in groups.items():
            updates.append({"产品": product, "监控类型": "SPC", "厂别": "ALL",
                            "周期类型": "月度", "时间标签": label,
                            **_values(_combine(children), total, rate)})
        # Retain the maintained counts for months predating weekly history.
        for row in rows.loc[rows["周期类型"].eq("月度")].to_dict("records"):
            label = row["时间标签"]
            if label not in groups and label <= month:
                if row["预警项目数"]:
                    raise ValueError(f"Missing weekly warning identities for {product}/{label}")
                updates.append({**row, "统计口径": BASELINE})
    result = annual_from_months(_replace_rows(history, pd.DataFrame(updates)), metric=metric, as_of=as_of)
    return result, pd.DataFrame(details, columns=["产品", "周度", "所属月份", "厂别", "站点", "参数", "周判定"])


def _values(population: Population, total: str, rate: str) -> dict:
    warnings = len(population.alerts)
    passed = population.total - warnings
    return {total: population.total, "预警项目数": warnings, "达标项目数": passed,
            rate: passed / population.total if population.total else 1.0, "统计口径": population.method}
