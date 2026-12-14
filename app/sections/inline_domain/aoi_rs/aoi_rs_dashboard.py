"""AOI_RS 报表 Dashboard：筛选（厂别/站点/Code名称）与三张图渲染。

图表口径：
1. By 月周天趋势图（两月、三周、七天，跳过空值向前补全）：
   值 = Σcode_qty ÷ 同 period 同站点过货 distinct sheet/glass 数，按 RS Code 分线，
   规格线取 type_flag=MWD_RATIO。
2. By Lot 别点线图：每 lot Σcode_qty，规格线 LOT_RATIO。
3. By Sheet 别点线图：每 sheet/glass Σcode_qty，规格线 SHEET_ID/GLASS_ID。

公共筛选与绘图管线位于 ``app.sections.inline_domain.shared``，本模块只保留
RS 业务差异：code 显示名（rs_code + code_desc）与按图表口径的单值规格线。
"""

from __future__ import annotations

import hashlib
import logging
from datetime import date
from pathlib import Path

import pandas as pd
import streamlit as st

from src.shared_kernel.config import ConfigLoader
from app.charts.inline_domain.aoi_rs_charts import (
    create_aoi_rs_point_chart,
    create_aoi_rs_trend_chart,
    iter_aoi_rs_chart_groups,
)
from app.sections.inline_domain.shared import (
    INLINE_FACTORY_OPTIONS,
    apply_report_filter,
    get_available_factories as _shared_available_factories,
    get_options_for_factory_steps,
    get_steps_for_factory as _shared_steps_for_factory,
    render_cascade_filters,
)
from app.sections.inline_domain.shared.alert_center import (
    build_oos_alert_display,
    filter_report_by_alert_keys,
    render_oos_alert_center,
)
from app.utils.step_labels import format_step_label
from src.inline_domain.core.aoi_rs.aoi_rs_decoration import (
    AOI_RS_OOS_DECORATION_FILE_NAME,
    AOI_RS_OOS_KEY_COLUMNS,
)
from src.inline_domain.core.shared.limit_alerts import build_limit_alerts
from src.inline_domain.infrastructure.shared.alert_ledger_repository import (
    load_alert_ledger,
)
from src.inline_domain.core.spc.spc_calculator import get_period_window_start

logger = logging.getLogger(__name__)

AOI_RS_FACTORY_OPTIONS = INLINE_FACTORY_OPTIONS

# Sheet 与 Lot 超规预警（PRD-2026-08-25 §4）：中文展示列与过滤键映射
AOI_RS_ALERT_COLUMNS = ["厂别", "站点", "RS Code", "图类型", "点位ID", "超规时间", "实测值", "规格上限"]
AOI_RS_ALERT_COLUMN_MAP = {
    "factory": "厂别",
    "step_id": "站点",
    "rs_code": "RS Code",
    "chart_kind": "图类型",
    "point_id": "点位ID",
    "sheet_start_time": "超规时间",
    "value": "实测值",
    "spec": "规格上限",
}
AOI_RS_ALERT_KEY_MAP = {"厂别": "factory", "站点": "step_id", "RS Code": "rs_code"}
# 过货帧无 rs_code，仅按 厂别+站点 过滤
AOI_RS_ALERT_PASS_THROUGH_KEY_MAP = {"厂别": "factory", "站点": "step_id"}
AOI_RS_ALERT_CHART_KIND_LABELS = {"lot": "By Lot", "sheet": "By Sheet"}


def render_saved_aoi_rs_alerts(
    product: str, *, reference_date: date, report: object | None = None,
    step_desc_map: dict[str, str] | None = None, publish_report: bool = True,
) -> None:
    """Read published Sheet/Lot and trend results independently of chart availability."""
    from app.sections.inline_domain.shared.alert_decision_admin import render_inline_alert_decisions
    from app.sections.shared.alert_results import read_alert_result
    from app.sections.inline_domain.aoi_rs.trend_alerts import render_aoi_rs_trend_alerts
    from src.inline_domain.core.shared.limit_alerts import previous_iso_week_range

    if publish_report and not publish_aoi_rs_report_alerts(product, reference_date, report):
        st.warning("趋势预警更新失败，请稍后重试。")
    render_inline_alert_decisions("aoi_rs", product)
    result = read_alert_result("aoi_rs_oos", product, reference_date)
    if result["state"] == "error":
        st.error("Sheet 与 Lot 超规预警数据暂不可用，请稍后重试。")
    else:
        iso = previous_iso_week_range(reference_date)[0].isocalendar()
        render_oos_alert_center(
            result["alerts"], title=f"Sheet 与 Lot 超规预警中心（上一周 {iso.year}-W{iso.week:02d}）",
            alert_label="Sheet 与 Lot 超规",
            has_source_data=result["state"] != "no_data", step_desc_map=step_desc_map,
        )
        if report is not None:
            try:
                render_aoi_rs_oos_alert_indicator_sections(
                    alerts_df=result["alerts"], rs_details_df=report.rs_details_df,
                    pass_through_df=report.pass_through_df, spec_df=report.spec_df,
                    indicators_df=report.indicators_df, lot_points_df=report.lot_points_df,
                    sheet_points_df=report.sheet_points_df, end_date=reference_date,
                    step_desc_map=step_desc_map,
                )
            except Exception:
                logger.exception("Optional AOI RS OOS alert charts unavailable")
                st.warning("Sheet 与 Lot 超规预警图像暂不可用。")
    trend = read_alert_result("aoi_rs_trend", product, reference_date)
    if trend["state"] == "error":
        st.error("趋势预警数据暂不可用，请稍后重试。")
    else:
        render_aoi_rs_trend_alerts(
            report, reference_date=reference_date, step_desc_map=step_desc_map,
            evaluation_df=trend.get("evaluation", trend["records"]),
            evaluation_summary=trend.get("metadata"),
        )


def publish_aoi_rs_report_alerts(product: str, reference_date: date, report: object | None) -> bool:
    """Publish a freshly produced report once, outside filter-triggered reruns."""
    if report is None or not hasattr(report, "trend_evaluation_df"):
        return True
    from src.inline_domain.composition import build_trend_alert_results
    try:
        build_trend_alert_results("aoi_rs").publish(product, reference_date, report.trend_evaluation_df)
    except Exception:
        logger.exception("AOI RS trend result publication failed")
        return False
    return True


@st.fragment
def render_aoi_rs_report_interaction(
    report: object, *, product: str, reference_date: date,
    step_desc_map: dict[str, str] | None = None, publication_failed: bool = False,
) -> None:
    factory, codes, steps, queried = render_aoi_rs_filters(
        indicator_df=report.indicators_df, step_desc_map=step_desc_map,
    )
    if publication_failed:
        st.warning("趋势预警更新失败，请稍后重试。")
    render_saved_aoi_rs_alerts(product, reference_date=reference_date, report=report,
                             step_desc_map=step_desc_map, publish_report=False)
    if not queried:
        st.info("当前筛选条件尚未查询。")
        return
    render_aoi_rs_indicator_sections(
        rs_details_df=filter_aoi_rs_report(report.rs_details_df, factory, codes, steps),
        pass_through_df=filter_aoi_rs_report(report.pass_through_df, factory, [], steps),
        spec_df=report.spec_df,
        indicators_df=filter_aoi_rs_report(report.indicators_df, factory, codes, steps),
        lot_points_df=filter_aoi_rs_report(report.lot_points_df, factory, codes, steps),
        sheet_points_df=filter_aoi_rs_report(report.sheet_points_df, factory, codes, steps),
        end_date=reference_date, step_desc_map=step_desc_map,
    )


def get_default_aoi_rs_start_date(end_date: date) -> date:
    """固定窗口起点：上一自然月 1 日。"""
    return get_period_window_start(end_date)


# ---------------------------------------------------------------------------
# 筛选
# ---------------------------------------------------------------------------


def get_available_factories(report_df: pd.DataFrame) -> list[str]:
    return _shared_available_factories(report_df, AOI_RS_FACTORY_OPTIONS)


def get_steps_for_factory(report_df: pd.DataFrame, selected_factory: str) -> list[str]:
    return _shared_steps_for_factory(report_df, selected_factory)


def get_codes_for_factory_steps(
    report_df: pd.DataFrame,
    selected_factory: str,
    selected_steps: list[str],
) -> list[str]:
    return get_options_for_factory_steps(report_df, selected_factory, selected_steps, "rs_code")


def render_aoi_rs_filters(
    indicator_df: pd.DataFrame,
    *,
    step_desc_map: dict[str, str] | None = None,
) -> tuple[str, list[str], list[str], bool]:
    """渲染厂别/站点/Code名称筛选与查询门控，返回 (factory, codes, steps, should_render)。"""
    return render_cascade_filters(
        indicator_df,
        key_prefix="aoi_rs",
        third_label="Code名称",
        third_column="rs_code",
        third_kind="code",
        factory_options=AOI_RS_FACTORY_OPTIONS,
        step_desc_map=step_desc_map,
    )


def filter_aoi_rs_report(
    report_df: pd.DataFrame,
    selected_factory: str,
    selected_codes: list[str],
    selected_steps: list[str],
) -> pd.DataFrame:
    """对含 factory/rs_code/step_id 列的数据框应用前端筛选。"""
    return apply_report_filter(
        report_df,
        selected_factory,
        selected_codes,
        selected_steps,
        third_column="rs_code",
    )


# ---------------------------------------------------------------------------
# 图表
# ---------------------------------------------------------------------------


def _alert_chart_key(chart_key_prefix: str, factory: str, step_id: str, code: str, slot: str) -> str:
    """图表 key：按（厂别/站点/Code）摘要 + 槽位生成，预警区用独立前缀与主筛选区隔离。"""
    digest = hashlib.sha256(f"{factory}|{step_id}|{code}".encode("utf-8")).hexdigest()[:16]
    return f"{chart_key_prefix}_{digest}_{slot}"


def render_aoi_rs_indicator_sections(
    *,
    rs_details_df: pd.DataFrame,
    pass_through_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    indicators_df: pd.DataFrame,
    lot_points_df: pd.DataFrame,
    sheet_points_df: pd.DataFrame,
    end_date: date,
    chart_key_prefix: str = "aoi_rs_report",
    step_desc_map: dict[str, str] | None = None,
) -> None:
    """按（厂别+站点）分组，组内每个 Code 一个默认展开的 Expander，并列渲染三张图。

    lot/sheet 点帧由 service 层完成超规修饰后传入，本层仅做筛选与渲染（D4）。
    chart_key_prefix 用于区分主筛选区和超规预警区，避免 plotly key 冲突。
    """
    if rs_details_df.empty or indicators_df.empty:
        st.info("当前筛选条件下暂无 AOI RS 数据。")
        return

    previous_group = None
    for group in iter_aoi_rs_chart_groups(
        rs_details_df=rs_details_df, pass_through_df=pass_through_df,
        spec_df=spec_df, indicators_df=indicators_df,
        lot_points_df=lot_points_df, sheet_points_df=sheet_points_df, end_date=end_date,
    ):
        if previous_group != (group.factory, group.step_id):
            st.subheader(f"{group.factory} | 站点 {format_step_label(group.step_id, step_desc_map)}")
            previous_group = (group.factory, group.step_id)
        with st.expander(
            f"{group.code_name} | 站点 {format_step_label(group.step_id, step_desc_map)}",
            expanded=True,
        ):
            for column, (slot, figure) in zip(st.columns(3), group.figures):
                with column:
                    st.plotly_chart(
                        figure, width="stretch",
                        key=_alert_chart_key(chart_key_prefix, group.factory, group.step_id, group.code, slot),
                        config={"scrollZoom": False},
                    )


# ---------------------------------------------------------------------------
# Sheet 与 Lot 超规预警（OOS，PRD-2026-08-25 §4）
# ---------------------------------------------------------------------------


def _load_aoi_rs_oos_decoration(product_dir: Path, prod_code: str, file_name: str = AOI_RS_OOS_DECORATION_FILE_NAME) -> pd.DataFrame | None:
    """只读加载 AOI_RS 超规修饰明细工作簿；读取失败（含企业加密 COM 回退失败）降级为 None。

    预警是纯只读消费，绝不触发工作簿写入；返回 None 表示"预警数据不可用"，
    页面据此展示降级提示，不阻断报表主体。
    """
    try:
        return load_alert_ledger(
            product_dir,
            file_name,
            prod_code,
            key_columns=AOI_RS_OOS_KEY_COLUMNS,
        )
    except Exception as exc:  # AlertLedgerReadError 及 COM 侧其他异常
        logger.warning(
            "[AOI_RS] OOS 预警明细加载失败，Sheet 与 Lot 超规预警降级为空：%s (%s)",
            product_dir / file_name,
            exc,
        )
        return None


@st.cache_data(show_spinner=False, ttl=ConfigLoader.get_cache_ttl_seconds())
def _load_cached_aoi_rs_oos_decoration(
    file_mtime_ns: int,
    file_size: int,
    prod_code: str,
    product_dir_str: str,
    file_name: str = AOI_RS_OOS_DECORATION_FILE_NAME,
    date_exclusion: tuple | None = None,
) -> pd.DataFrame | None:
    """按文件状态、产品与日期排除策略缓存，普通 rerun 不重复启动 COM。"""
    del file_mtime_ns, file_size, date_exclusion  # 仅作为缓存键参与
    return _load_aoi_rs_oos_decoration(Path(product_dir_str), prod_code, file_name)


def load_cached_aoi_rs_oos_decoration(
    file_mtime_ns: int,
    file_size: int,
    prod_code: str,
    product_dir_str: str,
    file_name: str = AOI_RS_OOS_DECORATION_FILE_NAME,
) -> pd.DataFrame | None:
    """Invalidate filtered workbook output when the exclusion policy changes."""
    return _load_cached_aoi_rs_oos_decoration(
        file_mtime_ns, file_size, prod_code, product_dir_str, file_name,
        ConfigLoader.get_inline_data_exclusion(),
    )


def build_aoi_rs_oos_alerts(
    decoration_df: pd.DataFrame | None,
    *,
    reference_date: date | None = None,
) -> pd.DataFrame:
    """筛选上一 ISO 周内 flag=FALSE 的明细并转为中文展示表（按超规时间倒序）。

    None / 空表 / 全部历史行无时间时返回带固定列结构的空表。
    """
    if decoration_df is None or decoration_df.empty:
        return pd.DataFrame(columns=AOI_RS_ALERT_COLUMNS)

    alerts_df = build_limit_alerts(
        decoration_df,
        time_column="sheet_start_time",
        reference_date=reference_date,
    )
    display_df = build_oos_alert_display(
        alerts_df,
        column_map=AOI_RS_ALERT_COLUMN_MAP,
        output_columns=AOI_RS_ALERT_COLUMNS,
    )
    if "图类型" in display_df.columns:
        display_df["图类型"] = display_df["图类型"].astype(str).replace(
            AOI_RS_ALERT_CHART_KIND_LABELS
        )
    if "超规时间" in display_df.columns:
        display_df["超规时间"] = display_df["超规时间"].astype(str)
    return display_df


def render_aoi_rs_oos_alert_indicator_sections(
    alerts_df: pd.DataFrame,
    *,
    rs_details_df: pd.DataFrame,
    pass_through_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    indicators_df: pd.DataFrame,
    lot_points_df: pd.DataFrame,
    sheet_points_df: pd.DataFrame,
    end_date: date,
    step_desc_map: dict[str, str] | None = None,
) -> None:
    """按预警键（厂别+站点+RS Code）自动过滤并渲染命中指标的图像，无需筛选器操作。"""
    if alerts_df.empty:
        return

    alert_rs_details_df = filter_report_by_alert_keys(rs_details_df, alerts_df, AOI_RS_ALERT_KEY_MAP)
    alert_pass_through_df = filter_report_by_alert_keys(
        pass_through_df, alerts_df, AOI_RS_ALERT_PASS_THROUGH_KEY_MAP
    )
    alert_indicators_df = filter_report_by_alert_keys(indicators_df, alerts_df, AOI_RS_ALERT_KEY_MAP)
    alert_lot_points_df = filter_report_by_alert_keys(lot_points_df, alerts_df, AOI_RS_ALERT_KEY_MAP)
    alert_sheet_points_df = filter_report_by_alert_keys(
        sheet_points_df, alerts_df, AOI_RS_ALERT_KEY_MAP
    )
    if alert_indicators_df.empty:
        st.warning("Sheet 与 Lot 超规预警指标暂无可绘制的 AOI RS 数据。")
        return

    indicator_count = (
        alert_indicators_df.groupby(["factory", "step_id", "rs_code"]).ngroups
        if {"factory", "step_id", "rs_code"}.issubset(alert_indicators_df.columns)
        else 0
    )
    with st.expander(f"🚨 Sheet 与 Lot 超规预警指标图像（{indicator_count} 个指标）", expanded=False):
        st.caption("系统按 Sheet 与 Lot 超规预警自动匹配图像。展开各指标可查看详情。")
        render_aoi_rs_indicator_sections(
            rs_details_df=alert_rs_details_df,
            pass_through_df=alert_pass_through_df,
            spec_df=spec_df,
            indicators_df=alert_indicators_df,
            lot_points_df=alert_lot_points_df,
            sheet_points_df=alert_sheet_points_df,
            end_date=end_date,
            chart_key_prefix="aoi_rs_alert",
            step_desc_map=step_desc_map,
        )
