"""Lot OOS detection and first-write decisions for the retained product ledger."""
from collections.abc import Mapping
from datetime import date

import pandas as pd

from src.shared_kernel.core.alert_history import refresh_alert_history

LOT_RELEASE_KEYS = ["超规 Lot ID", "异常 Code", "入库时间"]
LOT_HISTORY_INCOMPLETE = "history_incomplete"


def merge_lot_alert_history(
    history: pd.DataFrame, observations: pd.DataFrame, *, default_flag: bool, scope_changed: bool,
) -> pd.DataFrame:
    """Update facts by normalized Lot, defect and date. Only unseen keys get a default."""
    if scope_changed:
        history = history.assign(**{LOT_HISTORY_INCOMPLETE: True})
    current = observations.drop_duplicates(LOT_RELEASE_KEYS, keep="last")
    current = current.assign(**{LOT_HISTORY_INCOMPLETE: False})
    return refresh_alert_history(history, current, LOT_RELEASE_KEYS, default_flag=default_flag)


def compute_lot_oos_records(
    lot_data: dict | None, warning_lines: dict, time_period: int | None = 30,
    *, factory_mapping: Mapping[str, str] | None = None,
    previous_week_as_of: date | None = None,
) -> tuple[list[dict], int]:
    """扫描超规；传入参考日时仅选上一完整 ISO 周，否则沿用显式天数／全窗口。"""
    total_recent_lots = 0
    oos_records = []

    if lot_data and "code_level_details" in lot_data:
        all_dfs = []
        for group, df in lot_data["code_level_details"].items():
            if not df.empty and "lot_id" in df.columns and "warehousing_time" in df.columns:
                # The dictionary is already grouped by defect_group. Preserve
                # an explicit row group; use the group key for older inputs.
                all_dfs.append(df if "defect_group" in df else df.assign(defect_group=group))

        if all_dfs:
            combined_df = pd.concat(all_dfs, ignore_index=True)
            combined_df["warehousing_time"] = pd.to_datetime(
                combined_df["warehousing_time"], format="%Y%m%d", errors="coerce"
            )
            max_date = combined_df["warehousing_time"].max()

            if pd.notna(max_date):
                if previous_week_as_of is not None:
                    monday = pd.Timestamp(previous_week_as_of).normalize()
                    monday -= pd.Timedelta(days=monday.weekday())
                    start = monday - pd.Timedelta(days=7)
                    selected = combined_df["warehousing_time"].ge(start) & combined_df["warehousing_time"].lt(monday)
                else:
                    threshold_date = (max_date - pd.Timedelta(days=time_period)
                                      if time_period is not None else combined_df["warehousing_time"].min())
                    selected = combined_df["warehousing_time"].ge(threshold_date)
                recent_df = combined_df.loc[selected].copy()
                total_recent_lots = recent_df["lot_id"].nunique()

                for _, row in recent_df.iterrows():
                    code = str(row.get("defect_desc", "")).strip()
                    rate = row.get("defect_rate", 0.0)
                    spec_dict = warning_lines.get(code)
                    if not spec_dict:
                        continue
                    spec_limit = spec_dict.get("upper", 1.0)
                    if rate > spec_limit:
                        w_time = row.get("warehousing_time")
                        w_time_str = w_time.strftime("%Y/%m/%d") if pd.notna(w_time) else "-"
                        a_time = pd.to_datetime(row.get("array_input_time"), errors="coerce")
                        a_time_str = a_time.strftime("%Y/%m/%d") if pd.notna(a_time) else "-"
                        defect_count = int(row.get("defect_panel_count", 0)) if pd.notna(row.get("defect_panel_count")) else 0
                        spec_str = f"{(spec_limit or 0) * 100:.2f}%" if spec_limit < 1.0 else "无限制"
                        rate_str = f"{(rate or 0) * 100:.2f}%"
                        group = row.get("defect_group")
                        group = str(group).strip() if pd.notna(group) else None
                        oos_records.append({
                            "超规 Lot ID": row.get("lot_id", "Unknown"),
                            "异常 Code": code,
                            "管控规格线": spec_str,
                            "实际不良率": rate_str,
                            "不良panel数": defect_count,
                            "入库时间": w_time_str,
                            "阵列投入时间": a_time_str,
                            "defect_group": group,
                            "factory": (factory_mapping or {}).get(group),
                        })

    return oos_records, total_recent_lots


