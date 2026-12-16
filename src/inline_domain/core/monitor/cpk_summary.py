"""Compute current SPC capability detail from the source Sheet features."""
from __future__ import annotations

import pandas as pd

from src.inline_domain.core.spc.cpk_decoration import CAPABILITY_ALERT_THRESHOLD as CPK_THRESHOLD
from src.inline_domain.core.spc.spc_calculator import calculate_cpk
from src.shared_kernel.core.capability_facts import CPK_DETAIL_COLUMNS
from src.shared_kernel.core.report_periods import current_period_windows

__all__ = ["CPK_THRESHOLD", "CPK_DETAIL_COLUMNS", "build_current_cpk_detail"]

PERIOD_NAMES = {"年度": "year", "季度": "quarter", "月度": "month", "周度": "week"}


def build_current_cpk_detail(
    sheet_features: pd.DataFrame, *, end_date: pd.Timestamp
) -> pd.DataFrame:
    """Compute each period from its Sheet means, never from monthly CPK averages."""
    if sheet_features.empty:
        return pd.DataFrame(columns=CPK_DETAIL_COLUMNS)
    required = {"prod_code", "factory", "step_id", "param_name", "sheet_id",
                "sheet_start_time", "sheet_mean", "usl", "lsl"}
    if missing := required - set(sheet_features.columns):
        raise ValueError(f"CPK 原始特征缺少列: {sorted(missing)}")
    frame = sheet_features.copy()
    frame["sheet_start_time"] = pd.to_datetime(frame["sheet_start_time"], errors="coerce")
    records: list[dict[str, object]] = []
    group_columns = ["prod_code", "factory", "step_id", "param_name"]
    for order, window in enumerate(current_period_windows(end_date)):
        period = frame[frame["sheet_start_time"].ge(window.start)
                       & frame["sheet_start_time"].lt(window.end)]
        for keys, group in period.groupby(group_columns, dropna=False, sort=True):
            valid = group.dropna(subset=["sheet_mean", "usl", "lsl"])
            if valid.empty:
                continue
            mean = float(valid["sheet_mean"].mean())
            std = float(valid["sheet_mean"].std(ddof=1))
            usl, lsl = float(valid["usl"].iloc[0]), float(valid["lsl"].iloc[0])
            records.append({
                **dict(zip(group_columns, keys)),
                "period_type": PERIOD_NAMES[window.period_type],
                "period_label": window.time_label, "period_sort": order,
                "period_start": window.start, "period_end": window.end,
                "sample_count": valid["sheet_id"].nunique(),
                "mean_value": mean, "std_value": std, "usl": usl, "lsl": lsl,
                "cpk": calculate_cpk(mean, std, usl, lsl),
            })
    return pd.DataFrame(records, columns=CPK_DETAIL_COLUMNS)
