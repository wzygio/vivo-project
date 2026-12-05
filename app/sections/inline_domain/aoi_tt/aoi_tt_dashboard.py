"""AOI_TT 报表 Dashboard：筛选（厂别/站点/Code名称）与三张图渲染。

图表口径（与 AOI_RS 布局一致，规格线为 USL/UCL 双上限）：
1. By 月周天趋势图（两月、三周、七天，跳过空值向前补全）：
   值 = Σtt_qty ÷ 同 period 同站点检测 distinct sheet/glass 数，按 TT 分线，
   叠加 USL/UCL 规格线，双 Y 轴检测片数柱状。
2. By Lot 别点线图：每 lot 的 Lot 内平均每片 TT 个数（Σtt_qty ÷ Lot 内检测片数），叠加 USL/UCL。
3. By Sheet 别点线图：每 sheet/glass 的 TT 个数，叠加 USL/UCL。

另含单片异常（Sheet OOS）预警：只读加载修饰工作簿中上一 ISO 周 flag=FALSE 明细，
并按预警键自动过滤出图（见 docs/PRD/PRD-2026-08-25-Inline自动预警中心.md）。

公共筛选位于 ``app.sections.inline_domain.shared``，TT 绘图位于
``app.charts.inline_domain.aoi_tt``。
"""

from __future__ import annotations

import logging
import hashlib
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from app.charts.report_pdf import ReportChartRow
from app.components.report_export import clear_report_export, render_report_pdf_export
from app.utils.admin_mode import is_admin_mode
from src.shared_kernel.config import ConfigLoader
from app.charts.inline_domain.aoi_tt.chart import (
    create_aoi_tt_point_chart,
    create_aoi_tt_trend_chart,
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
    build_sheet_oos_alert_display,
    filter_report_by_alert_keys,
    render_sheet_oos_alert_center,
)
from app.utils.step_labels import format_step_label
from src.inline_domain.core.aoi_tt.aoi_tt_calculator import (
    PARTICLE_SIZE_OPTIONS,
    attach_spec_values,
    build_lot_point_df,
    build_period_throughput_df,
    build_period_trend_df,
    build_sheet_point_df,
)
from src.inline_domain.core.aoi_tt.aoi_tt_decoration import (
    AOI_TT_OOS_DECORATION_FILE_NAME,
    AOI_TT_OOS_KEY_COLUMNS,
)
from src.inline_domain.core.shared.sheet_oos_alerts import build_sheet_oos_alerts
from src.inline_domain.core.aoi_tt.stations import aoi_tt_station_mask
from src.inline_domain.infrastructure.shared.sheet_oos_decoration_repository import (
    SheetOosDecorationReadError,
    load_sheet_oos_decoration,
)
from src.inline_domain.core.spc.spc_calculator import get_period_window_start

logger = logging.getLogger(__name__)

AOI_TT_FACTORY_OPTIONS = INLINE_FACTORY_OPTIONS

# 单片异常预警展示列（中文）与过滤键映射（中文列 → 报表英文列）
AOI_TT_ALERT_COLUMN_MAP = {
    "factory": "厂别",
    "step_id": "站点",
    "tt_name": "TT名称",
    "sheet_id": "Sheet ID",
    "start_time": "超规时间",
    "tt_qty": "TT数量",
    "usl": "规格上限",
}
AOI_TT_ALERT_OUTPUT_COLUMNS = ["厂别", "站点", "TT名称", "Sheet ID", "超规时间", "TT数量", "规格上限"]
AOI_TT_ALERT_KEY_MAP = {"厂别": "factory", "站点": "step_id", "TT名称": "tt_name"}


def render_saved_aoi_tt_alerts(
    product: str, *, reference_date: date, report: object | None = None,
    step_desc_map: dict[str, str] | None = None, publish_report: bool = True,
) -> None:
    """Use committed Sheet/trend results; missing chart frames do not hide alerts."""
    from app.sections.inline_domain.shared.alert_decision_admin import render_inline_alert_decisions
    render_inline_alert_decisions("aoi_tt", product)
    from app.sections.shared.alert_results import read_alert_result
    from app.sections.inline_domain.aoi_tt.trend_alerts import render_aoi_tt_trend_alerts
    from src.inline_domain.core.shared.sheet_oos_alerts import previous_iso_week_range

    if publish_report and not publish_aoi_tt_report_alerts(product, reference_date, report):
        st.warning("趋势预警更新失败，请稍后重试。")
    result = read_alert_result("aoi_tt_sheet_oos", product, reference_date)
    if result["state"] == "error":
        st.error("单片异常预警数据暂不可用，请稍后重试。")
    else:
        iso = previous_iso_week_range(reference_date)[0].isocalendar()
        render_sheet_oos_alert_center(
            result["alerts"], title=f"单片异常预警中心（上一周 {iso.year}-W{iso.week:02d}）",
            has_source_data=result["state"] != "no_data", step_desc_map=step_desc_map,
        )
        if report is not None:
            try:
                render_aoi_tt_sheet_oos_alert_indicator_sections(
                    result["alerts"], tt_details_df=report.tt_details_df,
                    spec_df=report.spec_df, indicators_df=report.indicators_df,
                    end_date=reference_date, step_desc_map=step_desc_map,
                )
            except Exception:
                logger.exception("Optional AOI TT Sheet alert charts unavailable")
                st.warning("单片异常预警图像暂不可用。")
    trend = read_alert_result("aoi_tt_trend", product, reference_date)
    if trend["state"] == "error":
        st.error("趋势预警数据暂不可用，请稍后重试。")
    else:
        render_aoi_tt_trend_alerts(
            report, reference_date=reference_date, step_desc_map=step_desc_map,
            evaluation_df=trend.get("evaluation", trend["records"]),
        )


def publish_aoi_tt_report_alerts(product: str, reference_date: date, report: object | None) -> bool:
    """Publish normal production results without rerunning on local filters."""
    if report is None or not hasattr(report, "trend_evaluation_df"):
        return True
    from src.inline_domain.composition import build_trend_alert_results
    try:
        build_trend_alert_results("aoi_tt").publish(product, reference_date, report.trend_evaluation_df)
    except Exception:
        logger.exception("AOI TT trend result publication failed")
        return False
    return True


@st.fragment
def render_aoi_tt_report_interaction(
    report: object, *, product: str, reference_date: date,
    step_desc_map: dict[str, str] | None = None, publication_failed: bool = False,
    data_signature: tuple = (),
) -> None:
    factory, codes, steps, particles, queried = render_aoi_tt_filters(
        indicator_df=report.indicators_df, step_desc_map=step_desc_map,
    )
    if publication_failed:
        st.warning("趋势预警更新失败，请稍后重试。")
    render_saved_aoi_tt_alerts(product, reference_date=reference_date, report=report,
                             step_desc_map=step_desc_map, publish_report=False)
    export_key = "aoi_tt_report_pdf"
    can_export = (
        all((factory, steps, codes, particles))
        and is_admin_mode(st.query_params)
        and product in ConfigLoader.get_enabled_products()
    )
    if not (can_export or queried):
        clear_report_export(export_key)
        st.info("当前筛选条件尚未查询。")
        return

    available_details = report.tt_details_df
    if "particle_size" not in available_details.columns:
        available_details = available_details.assign(particle_size="Total")
    details = filter_aoi_tt_report(available_details, factory, codes, steps, particles)
    indicators = filter_aoi_tt_report(report.indicators_df, factory, codes, steps)
    chart_data = dict(
        tt_details_df=details, indicators_df=indicators,
        spec_df=report.spec_df,
        end_date=reference_date,
    )
    if can_export and not details.empty and not indicators.empty:
        chart_inputs = tuple(
            hashlib.sha256(pd.util.hash_pandas_object(frame).to_numpy().tobytes()).hexdigest()
            for frame in (details, indicators, report.spec_df)
        )
        station_labels = tuple(format_step_label(step, step_desc_map) for step in steps)
        start_date = get_default_aoi_tt_start_date(reference_date)
        render_report_pdf_export(
            key=export_key, title="AOI_TT监控报表",
            filename=f"AOI_TT_{product}_{start_date}_{reference_date}.pdf",
            selection=(product, data_signature, factory, tuple(steps), tuple(codes), tuple(particles),
                       station_labels, chart_inputs),
            start_date=start_date, end_date=reference_date,
            build_rows=lambda: _iter_aoi_tt_pdf_rows(product, step_desc_map, **chart_data),
        )
    else:
        clear_report_export(export_key)

    if queried:
        render_aoi_tt_indicator_sections(step_desc_map=step_desc_map, **chart_data)
    else:
        st.info("当前筛选条件尚未查询。")


def get_default_aoi_tt_start_date(end_date: date) -> date:
    """固定窗口起点：上一自然月 1 日。"""
    return get_period_window_start(end_date)


# ---------------------------------------------------------------------------
# 筛选
# ---------------------------------------------------------------------------


def get_available_factories(report_df: pd.DataFrame) -> list[str]:
    return _shared_available_factories(report_df, AOI_TT_FACTORY_OPTIONS)


def get_steps_for_factory(report_df: pd.DataFrame, selected_factory: str) -> list[str]:
    return _shared_steps_for_factory(report_df, selected_factory)


def get_codes_for_factory_steps(
    report_df: pd.DataFrame,
    selected_factory: str,
    selected_steps: list[str],
) -> list[str]:
    return get_options_for_factory_steps(report_df, selected_factory, selected_steps, "tt_name")


def render_aoi_tt_filters(
    indicator_df: pd.DataFrame,
    *,
    step_desc_map: dict[str, str] | None = None,
) -> tuple[str, list[str], list[str], list[str], bool]:
    """渲染厂别/站点/Code名称与 Particle Size 筛选。"""
    selected_particle_sizes: list[str] = []

    def render_particle_size_filter(factory: str) -> None:
        nonlocal selected_particle_sizes
        particle_size_options = (
            ["Total"] if factory == "OLED" else list(PARTICLE_SIZE_OPTIONS)
        )
        selected_particle_sizes = st.multiselect(
            "Particle Size",
            options=particle_size_options,
            default=particle_size_options,
            key="aoi_tt_particle_size_filter",
        )

    factory, codes, steps, should_render = render_cascade_filters(
        indicator_df,
        key_prefix="aoi_tt",
        third_label="Code名称",
        third_column="tt_name",
        third_kind="code",
        factory_options=AOI_TT_FACTORY_OPTIONS,
        step_desc_map=step_desc_map,
        additional_filter_renderer=render_particle_size_filter,
        additional_signature=lambda: tuple(selected_particle_sizes),
    )
    return factory, codes, steps, selected_particle_sizes, should_render


def filter_aoi_tt_report(
    report_df: pd.DataFrame,
    selected_factory: str,
    selected_codes: list[str],
    selected_steps: list[str],
    selected_particle_sizes: list[str] | None = None,
) -> pd.DataFrame:
    """对含 factory/tt_name/step_id 列的数据框应用前端筛选。"""
    filtered = apply_report_filter(
        report_df,
        selected_factory,
        selected_codes,
        selected_steps,
        third_column="tt_name",
    )
    if selected_particle_sizes is not None and "particle_size" in filtered.columns:
        filtered = filtered[filtered["particle_size"].isin(selected_particle_sizes)]
    return filtered


# ---------------------------------------------------------------------------
# 渲染
# ---------------------------------------------------------------------------


def _code_spec_map(
    indicators_df: pd.DataFrame,
    spec_df: pd.DataFrame,
) -> dict[str, tuple[float | None, float | None]]:
    """tt_name → (usl, ucl)（规格表无 factory 列，按 step_id+tt_name 匹配）。"""
    keyed = attach_spec_values(
        indicators_df[["step_id", "tt_name"]].drop_duplicates(),
        spec_df,
    )
    return {
        str(row.tt_name): (
            float(row.usl) if pd.notna(row.usl) else None,
            float(row.ucl) if pd.notna(row.ucl) else None,
        )
        for row in keyed.itertuples(index=False)
    }


def _build_particle_size_charts(
    *,
    particle_size: str,
    code: str,
    trend_df: pd.DataFrame,
    throughput_df: pd.DataFrame,
    lot_df: pd.DataFrame,
    sheet_df: pd.DataFrame,
    usl: float | None,
    ucl: float | None,
) -> tuple[tuple[str, go.Figure], ...]:
    """Build the three charts for screen and PDF from the same particle slice."""
    trend_points = trend_df[
        (trend_df["tt_name"].astype(str) == code)
        & (trend_df["particle_size"].astype(str) == particle_size)
    ]
    lot_points = lot_df[
        (lot_df["tt_name"].astype(str) == code)
        & (lot_df["particle_size"].astype(str) == particle_size)
    ]
    sheet_points = sheet_df[
        (sheet_df["tt_name"].astype(str) == code)
        & (sheet_df["particle_size"].astype(str) == particle_size)
    ]
    trend_title = "月周天趋势（平均每片 TT 个数）"
    lot_title = "By Lot（Lot 内平均每片 TT 个数）"
    sheet_title = "By Sheet（每片的 TT 个数）"
    return (
        (trend_title, create_aoi_tt_trend_chart(
            trend_df=trend_points, throughput_df=throughput_df, usl=usl, ucl=ucl,
            code_name=code, title=trend_title,
        )),
        (lot_title, create_aoi_tt_point_chart(
            point_df=lot_points, id_col="lot_id", code_specs={code: (usl, ucl)},
            title=lot_title, y_title="平均每片 TT 个数", y_col="value",
        )),
        (sheet_title, create_aoi_tt_point_chart(
            point_df=sheet_points, id_col="sheet_id", code_specs={code: (usl, ucl)},
            title=sheet_title, y_title="TT 个数",
        )),
    )


def _render_particle_size_charts(
    *, particle_size: str, chart_key_prefix: str, code: str, **chart_inputs,
) -> None:
    st.markdown(f"**Particle Size：{particle_size}**")
    figures = _build_particle_size_charts(particle_size=particle_size, code=code, **chart_inputs)
    digest = hashlib.sha256(f"{chart_key_prefix}|{code}|{particle_size}".encode("utf-8")).hexdigest()[:16]
    for column, slot, (_, figure) in zip(st.columns(3), ("trend", "lot", "sheet"), figures):
        with column:
            st.plotly_chart(
                figure, width="stretch", key=f"{chart_key_prefix}_{digest}_{slot}",
                config={"scrollZoom": False},
            )


@dataclass(frozen=True)
class _IndicatorChartInputs:
    factory: str
    step_id: str
    code: str
    particle_sizes: tuple[str, ...]
    inputs: dict


def _iter_indicator_chart_inputs(
    *,
    tt_details_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    indicators_df: pd.DataFrame,
    end_date: date,
    aggregation_details_df: pd.DataFrame | None = None,
) -> Iterator[_IndicatorChartInputs]:
    if "particle_size" not in tt_details_df.columns:
        tt_details_df = tt_details_df.assign(particle_size="Total")
    # Alert selection must not shrink station denominators or its date axis.
    source = tt_details_df if aggregation_details_df is None else aggregation_details_df
    trend_df = build_period_trend_df(source, end_date)
    throughput_df = build_period_throughput_df(source, end_date)
    lot_df = build_lot_point_df(source)
    sheet_df = build_sheet_point_df(source)

    groups = (
        indicators_df[["factory", "step_id"]]
        .drop_duplicates()
        .sort_values(["factory", "step_id"], kind="stable")
    )
    for group in groups.itertuples(index=False):
        factory, step_id = str(group.factory), str(group.step_id)
        group_indicators = indicators_df[
            (indicators_df["factory"].astype(str) == factory)
            & (indicators_df["step_id"].astype(str) == step_id)
        ]
        step_trend = trend_df[
            (trend_df["factory"].astype(str) == factory)
            & (trend_df["step_id"].astype(str) == step_id)
        ]
        step_throughput = throughput_df[
            (throughput_df["factory"].astype(str) == factory)
            & (throughput_df["step_id"].astype(str) == step_id)
        ]
        step_lot = lot_df[
            (lot_df["factory"].astype(str) == factory)
            & (lot_df["step_id"].astype(str) == step_id)
        ]
        step_sheet = sheet_df[
            (sheet_df["factory"].astype(str) == factory)
            & (sheet_df["step_id"].astype(str) == step_id)
        ]
        code_specs = _code_spec_map(group_indicators, spec_df)

        for indicator in group_indicators.itertuples(index=False):
            code = str(indicator.tt_name)
            usl, ucl = code_specs.get(code, (None, None))
            available_sizes = set(
                tt_details_df.loc[
                    tt_details_df["factory"].astype(str).eq(factory)
                    & tt_details_df["step_id"].astype(str).eq(step_id)
                    & tt_details_df["tt_name"].astype(str).eq(code),
                    "particle_size",
                ].astype(str)
            )
            yield _IndicatorChartInputs(
                factory, step_id, code,
                tuple(size for size in PARTICLE_SIZE_OPTIONS if size in available_sizes),
                dict(trend_df=step_trend, throughput_df=step_throughput, lot_df=step_lot,
                     sheet_df=step_sheet, usl=usl, ucl=ucl),
            )


def render_aoi_tt_indicator_sections(
    *,
    tt_details_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    indicators_df: pd.DataFrame,
    end_date: date,
    step_desc_map: dict[str, str] | None = None,
    chart_key_prefix: str = "aoi_tt_report",
    aggregation_details_df: pd.DataFrame | None = None,
) -> None:
    """按厂别和站点展示各 TT 指标与粒径图。"""
    if tt_details_df.empty or indicators_df.empty:
        st.info("当前筛选条件下暂无 AOI TT 数据。")
        return
    previous_station = None
    for indicator in _iter_indicator_chart_inputs(
        tt_details_df=tt_details_df, spec_df=spec_df, indicators_df=indicators_df,
        end_date=end_date, aggregation_details_df=aggregation_details_df,
    ):
        station = (indicator.factory, indicator.step_id)
        step_label = format_step_label(indicator.step_id, step_desc_map)
        if station != previous_station:
            st.subheader(f"{indicator.factory} | 站点 {step_label}")
            previous_station = station
        with st.expander(f"{indicator.code} | 站点 {step_label}", expanded=True):
            for particle_size in indicator.particle_sizes:
                _render_particle_size_charts(
                    particle_size=particle_size, code=indicator.code,
                    chart_key_prefix=f"{chart_key_prefix}_{indicator.factory}_{indicator.step_id}",
                    **indicator.inputs,
                )


def _iter_aoi_tt_pdf_rows(
    product: str, step_desc_map: dict[str, str] | None, **chart_data,
) -> Iterator[ReportChartRow]:
    for indicator in _iter_indicator_chart_inputs(**chart_data):
        label = format_step_label(indicator.step_id, step_desc_map)
        for particle_size in indicator.particle_sizes:
            figures = _build_particle_size_charts(particle_size=particle_size, code=indicator.code, **indicator.inputs)
            yield ReportChartRow(
                product, indicator.factory, f"{indicator.code} | 站点 {label} | Particle Size: {particle_size}",
                figures,
            )


# ---------------------------------------------------------------------------
# 单片异常（Sheet OOS）预警：上一 ISO 周 flag=FALSE 明细 + 命中指标自动出图
# ---------------------------------------------------------------------------


@st.cache_data(
    show_spinner=False,
    max_entries=3,
    ttl=ConfigLoader.get_cache_ttl_seconds(),
)
def _load_aoi_tt_oos_decoration_cached(
    prod_code: str,
    file_mtime_ns: int,
    file_size: int,
    workbook_path: str = "",
    date_exclusion: tuple | None = None,
) -> pd.DataFrame | None:
    """只读加载当前产品的 Sheet OOS 修饰明细；缓存键含文件状态与排除策略。

    读取失败（含企业加密文件 COM 回退失败）降级返回 None，绝不阻断页面、
    也绝不触发工作簿写入。
    """
    del date_exclusion  # Resolved policy participates in the cache key.
    path = Path(workbook_path) if workbook_path else ConfigLoader.get_domain_resource_path("inline_domain", "aoi_tt_sheet_oos_decoration", AOI_TT_OOS_DECORATION_FILE_NAME)
    try:
        return load_sheet_oos_decoration(
            path.parent,
            path.name,
            prod_code,
            key_columns=AOI_TT_OOS_KEY_COLUMNS,
        )
    except SheetOosDecorationReadError:
        logger.warning("[AOI_TT] Sheet OOS decoration unreadable for %s, alerts degraded", prod_code)
        return None
    except Exception:  # noqa: BLE001 - 预警只读消费，任何异常都降级
        logger.exception("[AOI_TT] failed to load Sheet OOS decoration for %s", prod_code)
        return None


def load_aoi_tt_oos_decoration(prod_code: str) -> pd.DataFrame | None:
    """加载当前产品的 Sheet OOS 修饰明细（用于单片异常预警）。

    文件不存在时直接返回 None；存在时按 (mtime_ns, size) 命中 st.cache_data，
    普通 rerun 不会重复读取工作簿。
    """
    decoration_path = (
        ConfigLoader.get_domain_resource_path("inline_domain", "aoi_tt_sheet_oos_decoration", AOI_TT_OOS_DECORATION_FILE_NAME)
    )
    try:
        stat = decoration_path.stat()
    except OSError:
        return None
    return _load_aoi_tt_oos_decoration_cached(
        prod_code, stat.st_mtime_ns, stat.st_size, str(decoration_path),
        ConfigLoader.get_inline_data_exclusion(),
    )


def build_aoi_tt_sheet_oos_alerts(
    decoration_df: pd.DataFrame | None,
    reference_date: date | pd.Timestamp | None = None,
) -> pd.DataFrame:
    """构建单片异常预警展示表：上一 ISO 周内 flag=FALSE 的明细，中文列、按时间倒序。"""
    if decoration_df is None or decoration_df.empty:
        return pd.DataFrame(columns=AOI_TT_ALERT_OUTPUT_COLUMNS)
    alerts = build_sheet_oos_alerts(
        decoration_df.loc[aoi_tt_station_mask(
            decoration_df["step_id"], ConfigLoader.get_aoi_tt_station_suffixes(),
        )],
        time_column="start_time",
        reference_date=reference_date,
    )
    display = build_sheet_oos_alert_display(
        alerts,
        column_map=AOI_TT_ALERT_COLUMN_MAP,
        output_columns=AOI_TT_ALERT_OUTPUT_COLUMNS,
    )
    if "超规时间" in display.columns:
        display["超规时间"] = display["超规时间"].astype(str)
    return display


def render_aoi_tt_sheet_oos_alert_indicator_sections(
    alerts_df: pd.DataFrame,
    *,
    tt_details_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    indicators_df: pd.DataFrame,
    end_date: date,
    step_desc_map: dict[str, str] | None = None,
) -> None:
    """按预警键自动过滤并渲染命中指标的图像（无需手动筛选）。

    ``render_aoi_tt_indicator_sections`` 的 st.plotly_chart 未显式传 key，预警区与
    手动筛选区即使渲染同一指标，Streamlit 也会按调用位置生成不同内部 key，无冲突风险。
    """
    if alerts_df.empty:
        return

    alert_tt_details_df = filter_report_by_alert_keys(tt_details_df, alerts_df, AOI_TT_ALERT_KEY_MAP)
    alert_indicators_df = filter_report_by_alert_keys(indicators_df, alerts_df, AOI_TT_ALERT_KEY_MAP)
    if alert_indicators_df.empty or alert_tt_details_df.empty:
        st.warning("预警指标暂无可绘制的 AOI TT 数据。")
        return

    indicator_count = (
        alert_indicators_df.groupby(["factory", "step_id", "tt_name"]).ngroups
        if {"factory", "step_id", "tt_name"}.issubset(alert_indicators_df.columns)
        else 0
    )
    with st.expander(f"🚨 单片异常预警指标图像（{indicator_count} 个指标）", expanded=False):
        st.caption("以下图像由单片异常预警自动匹配，无需通过筛选器查询；每个指标保留独立的子折叠面板。")
        render_aoi_tt_indicator_sections(
            tt_details_df=alert_tt_details_df,
            spec_df=spec_df,
            indicators_df=alert_indicators_df,
            end_date=end_date,
            step_desc_map=step_desc_map,
            chart_key_prefix="aoi_tt_oos_alert",
        )
