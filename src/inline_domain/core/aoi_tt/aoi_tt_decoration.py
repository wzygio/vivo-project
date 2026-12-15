"""AOI_TT Sheet/Lot 超规预警与单片修饰：工作簿三态 flag + 默认自动截断。

与 SPC/CTQ 对齐（见 references/domain/inline_domain/shared/rules-inline-alert-decoration.md）：

- 工作簿 `resources/inline_domain/aoi_tt/aoi_tt_oos_decoration.xlsx`，每产品一个 sheet，
  复用共享引擎的三态语义：flag=Delete 删除该行、False 释放真实值、True（默认）自动截断；
- 仅产品明细页的 flag 生效。新键初始化一次，已有键保留人工决定，历史行不参与本次图表。
- 无工作簿 / 缺产品 sheet 时按空修饰语义处理，超过 UCL 的行默认截断到 UCL 内；
- OOS 工作簿明细仍按 USL 判定；自动截断使用 UCL，缺失时不回退到 USL；
- 配置命中的参数豁免自动截断并保留真实值，Delete 仍优先；
- 截断算法与 flag 机制均来自 core/shared（单一算法来源）。
- 可配置的厂别日期排除先于三态修饰执行，不受 False 或参数豁免影响。
- 专用厂别/显示日期窗口内，以可配置的 UCL 比例触发并生成区间内稳定整数哈希值；
  窗口外及其他厂别沿用上述常规 UCL 修饰，专用规则见 aoi_tt_special_decoration。
"""

from __future__ import annotations

from collections.abc import Iterable

import pandas as pd

from src.inline_domain.core.aoi_tt.alert_points import (
    TT_POINT_COLUMNS, TT_POINT_KEYS, TT_SHEET_KEYS, build_tt_alert_points, normalize_tt_identity,
)
from src.inline_domain.core.shared.alert_ledger_names import OOS_WORKBOOK_NAMES
from src.inline_domain.core.shared.aoi_ledger import current_aoi_detail

from src.inline_domain.core.shared.auto_decoration import apply_tri_state_decoration
from src.inline_domain.core.shared.decoration_window import DecorationWindow, decoration_window_mask
from src.inline_domain.core.aoi_tt.aoi_tt_special_decoration import (
    DEFAULT_SHEET_SPEC_RATIOS,
    apply_aoi_tt_special_decoration,
)

AOI_TT_OOS_DECORATION_FILE_NAME = OOS_WORKBOOK_NAMES["aoi_tt"]
AOI_TT_OOS_KEY_COLUMNS = TT_POINT_KEYS
AOI_TT_OOS_DETAIL_COLUMNS = [*TT_POINT_COLUMNS, "usl"]


def _spec_map(spec_df: pd.DataFrame, upper_col: str) -> pd.DataFrame:
    if spec_df.empty or upper_col not in spec_df.columns:
        return pd.DataFrame(columns=["step_id", "tt_name", upper_col])
    specs = spec_df[["step_id", "tt_name", upper_col]].copy()
    specs[upper_col] = pd.to_numeric(specs[upper_col], errors="coerce")
    return specs.dropna(subset=[upper_col]).drop_duplicates(["step_id", "tt_name"], keep="first")


def build_aoi_tt_oos_detail(tt_details_df: pd.DataFrame, spec_df: pd.DataFrame) -> pd.DataFrame:
    """列出单片 TT 数量或批次平均每片 TT 数量超过 USL 的点。"""
    if tt_details_df.empty:
        return pd.DataFrame(columns=AOI_TT_OOS_DETAIL_COLUMNS)
    specs = _spec_map(spec_df, "usl")
    if specs.empty:
        return pd.DataFrame(columns=AOI_TT_OOS_DETAIL_COLUMNS)

    merged = build_tt_alert_points(tt_details_df).merge(specs, on=["step_id", "tt_name"], how="inner")
    detail = merged[pd.to_numeric(merged["tt_qty"], errors="coerce") > merged["usl"]]
    if detail.empty:
        return pd.DataFrame(columns=AOI_TT_OOS_DETAIL_COLUMNS)
    return (
        detail.reindex(columns=AOI_TT_OOS_DETAIL_COLUMNS)
        .sort_values(["factory", "step_id", "tt_name", "start_time", "chart_kind", "point_id"], kind="stable")
        .reset_index(drop=True)
    )


def apply_aoi_tt_decoration(
    tt_details_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    decoration_df: pd.DataFrame,
    exempt_param_name_contains: Iterable[str] | None = None,
    *,
    special_factories: Iterable[str] = (),
    decoration_window: DecorationWindow | None = None,
    sheet_spec_ratios: tuple[float, float] = DEFAULT_SHEET_SPEC_RATIOS,
) -> pd.DataFrame:
    """Apply factory/date-scoped or standard tri-state UCL decoration."""
    # A Lot release or deletion applies only to its alert, never to its members.
    decoration_df = normalize_tt_identity(current_aoi_detail(decoration_df))
    if "chart_kind" in decoration_df:
        decoration_df = decoration_df.loc[decoration_df["chart_kind"].eq("sheet")].copy()
        decoration_df["sheet_id"] = decoration_df["point_id"]
    decorated_df = tt_details_df.copy()
    exemptions = tuple(exempt_param_name_contains or ())
    factories = {name.strip().upper() for name in special_factories}
    if not decorated_df.empty:
        specs = _spec_map(spec_df, "ucl")
        if not specs.empty:
            attached = decorated_df.merge(
                specs.rename(columns={"ucl": "_ooc_ucl"}),
                on=["step_id", "tt_name"],
                how="left",
            )
            active = pd.Series(False, index=attached.index)
            if factories:
                active = (
                    attached["factory"].astype("string").str.strip().str.upper().isin(factories)
                    & decoration_window_mask(attached["start_time"], decoration_window)
                )
            attached["_decoration_order"] = range(len(attached))
            standard = apply_tri_state_decoration(
                attached.loc[~active],
                decoration_df,
                key_columns=TT_SHEET_KEYS,
                value_col="tt_qty",
                spec_col="_ooc_ucl",
                parameter_col="tt_name",
                exempt_param_name_contains=exemptions,
            )
            special = apply_aoi_tt_special_decoration(
                attached.loc[active], decoration_df,
                key_columns=TT_SHEET_KEYS,
                exempt_param_name_contains=exemptions,
                sheet_spec_ratios=sheet_spec_ratios,
            )
            decorated_df = pd.concat([standard, special], ignore_index=True).sort_values(
                "_decoration_order", kind="stable",
            ).drop(columns=["_ooc_ucl", "_decoration_order"]).reset_index(drop=True)

    return decorated_df
