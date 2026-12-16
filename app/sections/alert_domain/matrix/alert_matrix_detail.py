"""自动预警矩阵点击详情的懒加载与渲染（PRD §4.2 / D1，Phase 5）。

契约：

- **懒加载**：未选中单元格（session_state 无 ``MATRIX_SELECTION_STATE_KEY``）时
  不产生任何详情计算；选中后按 ``detail_key`` 经 ``get_cached_matrix_detail``
  （st.cache_data，键 = detail_key + 参考日 + 单元格输入签名）加载；Yield
  详情额外跟踪规格、修饰与趋势/Lot/Sheet 版本，同一版输入再次打开命中缓存；
- **ADR-0001**：详情数据包只含原生载荷（DataFrame / dict / list / 标量），
  各域 ViewModel 在缓存边界外即时消费，不进入缓存；
- **图像复用**：CPK / CPM 按台账预警键加载 SPC 原图；与
  SPC 单片异常一起走 ``render_spc_indicator_sections`` 的
  RenderGate ``collect_memoized``；CTQ 走 ``render_ctq_indicator_sections``
  （同款 memo 参数）；Yield 走 ``render_alert_code_expanders``
  （collect_memoized）；Q-Time 由本层 RenderGate ``collect_memoized`` 包装
  ``build_qtime_figure``；AOI_TT / AOI_RS 复用各自
  ``render_*_indicator_sections``（其页面同样每次 rerun 重建图像，数据层已
  全部命中缓存）。chart key 统一 ``matrix_detail`` 前缀，与其他区域隔离；
- **降级**：详情加载失败仅在该单元格详情区显示 error，不影响矩阵本体。
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Callable, Mapping
from datetime import date
from functools import partial
from typing import Any

import pandas as pd
import streamlit as st

from app.manager.render_gate import RenderGate
from app.sections.alert_domain.matrix.alert_matrix import MATRIX_SELECTION_STATE_KEY, PARTS_OK_MESSAGE
from app.sections.alert_domain.matrix.alert_matrix_cache import load_all_product_qtime_monitoring
from app.sections.alert_domain.matrix.detail_inputs import (
    DetailLoader, _resolve_db_manager, _spc_detail_signature, _yield_detail_signature,
    build_default_detail_loaders, load_detail,
)
from app.sections.inline_domain.shared.alert_center import render_oos_alert_center
from src.alert_domain.core.shared.results import (
    CELL_STATE_ALERT, CELL_STATE_ERROR, CELL_STATE_NO_DATA, CELL_STATE_OK,
)
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.indicator_cache import get_indicator_product_revision
from app.sections.shared.published_alert_snapshots import (
    PUBLISHED_ALERT_ROWS, load_published_detail, published_alert_signature,
)
logger = logging.getLogger(__name__)

MATRIX_DETAIL_CHART_KEY_PREFIX = "matrix_detail"

# ---------------------------------------------------------------------------
# 缓存边界（ADR-0001：原生载荷进出）
# ---------------------------------------------------------------------------
@st.cache_data(
    show_spinner=False,
    max_entries=128,
    ttl=ConfigLoader.get_cache_ttl_seconds(),
)
def _cached_matrix_detail_bundle(
    detail_key: str,
    reference_date: str,
    signature: str,
    _loader: Callable[[], dict[str, Any]],
) -> dict[str, Any]:
    """详情缓存：单元格身份 + 参考日 + 该单元格版本；不使用整板版本。"""
    del detail_key, reference_date, signature  # 仅作为缓存键参与
    return _loader()


def get_cached_matrix_detail(
    *,
    detail_key: str,
    reference_date: date,
    signature: str,
    _loader: Callable[[], dict[str, Any]],
) -> dict[str, Any]:
    """详情数据包的缓存入口（再次打开同单元格命中缓存，不重算）。"""
    return _cached_matrix_detail_bundle(
        detail_key,
        reference_date.isoformat(),
        signature,
        _loader,
    )


def _detail_charts_signature(
    row_key: str,
    prod_code: str,
    alerts_df: pd.DataFrame,
    memo_base: str,
) -> str:
    """本指标/产品 revision + 单元格签名 + 预警指纹，与整板生成时间无关。"""
    revision = get_indicator_product_revision(row_key, prod_code)
    fingerprint = hashlib.sha256(
        f"{len(alerts_df)}|{alerts_df.astype(str).to_csv(index=False)}".encode("utf-8")
    ).hexdigest()[:16]
    return f"matrix_detail|{row_key}|{prod_code}|rev={revision}|{memo_base}|alerts={fingerprint}"


def _indicator_count(frame: pd.DataFrame, key_columns: list[str]) -> int:
    if frame.empty or not set(key_columns).issubset(frame.columns):
        return 0
    return int(frame.groupby(key_columns).ngroups)


def _render_oos_detail(
    bundle: Mapping[str, Any],
    *,
    row_key: str,
    prod_code: str,
    week_label: str,
    step_desc_map: dict[str, str] | None,
    memo_base: str,
) -> None:
    from app.sections.inline_domain.aoi_rs.aoi_rs_dashboard import (
        render_aoi_rs_indicator_sections,
    )
    from app.sections.inline_domain.aoi_tt.aoi_tt_dashboard import (
        render_aoi_tt_indicator_sections,
    )
    from app.sections.inline_domain.ctq.ctq_dashboard import (
        render_ctq_indicator_sections,
    )
    from app.sections.inline_domain.spc.spc_dashboard import (
        render_spc_indicator_sections,
    )

    scope = str(bundle["scope"])
    alerts_df = bundle["alerts_df"]
    frames = bundle["frames"]

    alert_label = "Sheet 与 Lot 超规" if scope in {"aoi_rs", "aoi_tt"} else "单片异常"
    render_oos_alert_center(
        alerts_df,
        title=f"{alert_label}预警明细（上一周 {week_label}）",
        alert_label=alert_label,
        has_source_data=True,
        step_desc_map=step_desc_map,
    )
    if alerts_df.empty:
        return

    key_columns = {
        "spc": ["factory", "step_id", "param_name"],
        "ctq": ["factory", "step_id", "param_name"],
        "aoi_tt": ["factory", "step_id", "tt_name"],
        "aoi_rs": ["factory", "step_id", "rs_code"],
    }[scope]
    indicator_frame = frames.get("indicators_df")
    if indicator_frame is None:
        indicator_frame = frames.get("sheet_features_df", pd.DataFrame())
    count = _indicator_count(indicator_frame, key_columns)

    with st.expander(f"🚨 自动预警指标图像（{count} 个指标）", expanded=False):
        st.caption(f"以下图像由{alert_label}预警自动匹配，无需通过筛选器查询；每个指标保留独立的子折叠面板。")
        if scope == "spc":
            if frames["sheet_features_df"].empty:
                st.warning("预警指标暂无可绘制的 Sheet 数据。")
                return
            render_spc_indicator_sections(
                period_capability_df=frames["period_capability_df"],
                sheet_features_df=frames["sheet_features_df"],
                raw_measurements_df=frames["raw_measurements_df"],
                period_box_source=ConfigLoader.get_spc_period_box_source(),
                memo_signature=_detail_charts_signature(
                    row_key, prod_code, alerts_df, memo_base
                ),
                memo_state_key="matrix_detail_spc_oos_charts_memo",
                chart_key_prefix=f"{MATRIX_DETAIL_CHART_KEY_PREFIX}_spc_oos",
                step_desc_map=step_desc_map,
                reference_date=date.fromisoformat(bundle["end_date"]),
            )
        elif scope == "ctq":
            if frames["sheet_features_df"].empty:
                st.warning("预警指标暂无可绘制的 Sheet 数据。")
                return
            render_ctq_indicator_sections(
                sheet_features_df=frames["sheet_features_df"],
                raw_measurements_df=frames["raw_measurements_df"],
                period_box_source=ConfigLoader.get_spc_period_box_source(),
                step_desc_map=step_desc_map,
                chart_key_prefix=f"{MATRIX_DETAIL_CHART_KEY_PREFIX}_ctq_oos",
                memo_signature=_detail_charts_signature(
                    row_key, prod_code, alerts_df, memo_base
                ),
                memo_state_key="matrix_detail_ctq_oos_charts_memo",
            )
        elif scope == "aoi_tt":
            if frames["indicators_df"].empty or frames["tt_details_df"].empty:
                st.warning("预警指标暂无可绘制的 AOI TT 数据。")
                return
            render_aoi_tt_indicator_sections(
                tt_details_df=frames["tt_details_df"],
                spec_df=frames["spec_df"],
                indicators_df=frames["indicators_df"],
                end_date=date.fromisoformat(bundle["end_date"]),
                step_desc_map=step_desc_map,
            )
        elif scope == "aoi_rs":
            if frames["indicators_df"].empty:
                st.warning("Sheet 与 Lot 超规预警指标暂无可绘制的 AOI RS 数据。")
                return
            render_aoi_rs_indicator_sections(
                rs_details_df=frames["rs_details_df"],
                pass_through_df=frames["pass_through_df"],
                spec_df=frames["spec_df"],
                indicators_df=frames["indicators_df"],
                lot_points_df=frames["lot_points_df"],
                sheet_points_df=frames["sheet_points_df"],
                end_date=date.fromisoformat(bundle["end_date"]),
                chart_key_prefix=f"{MATRIX_DETAIL_CHART_KEY_PREFIX}_aoi_rs",
                step_desc_map=step_desc_map,
            )


def _render_spc_capability_detail(
    bundle: Mapping[str, Any],
    *,
    row_key: str,
    prod_code: str,
    week_label: str,
    step_desc_map: dict[str, str] | None,
    memo_base: str,
    metric: str = "cpk",
) -> None:
    from app.sections.inline_domain.spc.spc_dashboard import (
        CPK_ALERT_THRESHOLD,
        CPM_ALERT_THRESHOLD,
        render_spc_indicator_sections,
    )
    from app.utils.step_labels import format_step_label

    alerts_df = bundle["alerts_df"]
    frames = bundle["frames"]
    label = metric.upper()
    threshold = CPK_ALERT_THRESHOLD if metric == "cpk" else CPM_ALERT_THRESHOLD
    with st.expander(
        f"{label} 预警明细（上一周 {week_label}，{label} < {threshold:.2f}）",
        expanded=True,
    ):
        if alerts_df.empty:
            st.caption(f"当前已无上一周 {label} 预警（数据可能已更新）。")
            return
        st.error(f"检测到 {len(alerts_df)} 条 {label} 预警，请关注。")
        display_df = alerts_df
        if step_desc_map and "站点" in alerts_df.columns:
            display_df = alerts_df.copy()
            display_df["站点"] = display_df["站点"].map(
                lambda step: format_step_label(step, step_desc_map)
            )
        st.dataframe(
            display_df,
            column_config={
                f"{label}值": st.column_config.NumberColumn(f"{label}值", format="%.3f")
            },
            hide_index=True,
            width="stretch",
        )

    if frames["sheet_features_df"].empty:
        st.warning("预警指标暂无可绘制的 Sheet 数据。")
        return
    count = _indicator_count(frames["sheet_features_df"], ["factory", "step_id", "param_name"])
    with st.expander(f"🚨 {label} 自动预警指标图像（{count} 个指标）", expanded=True):
        render_spc_indicator_sections(
            period_capability_df=frames["period_capability_df"],
            sheet_features_df=frames["sheet_features_df"],
            raw_measurements_df=frames["raw_measurements_df"],
            period_box_source=ConfigLoader.get_spc_period_box_source(),
            memo_signature=_detail_charts_signature(row_key, prod_code, alerts_df, memo_base),
            memo_state_key=f"matrix_detail_{metric}_charts_memo",
            chart_key_prefix=f"{MATRIX_DETAIL_CHART_KEY_PREFIX}_spc_{metric}",
            step_desc_map=step_desc_map,
            reference_date=date.fromisoformat(bundle["end_date"]),
        )


def _render_yield_detail(
    bundle: Mapping[str, Any],
    *,
    prod_code: str,
    week_label: str,
    memo_base: str = "",
) -> None:
    from app.sections.yield_domain.yield_dashboard import render_alert_code_expanders

    mode = str(bundle["yield_mode"])
    records = list(bundle["records"])
    title = (
        f"Lot 超规预警明细（上一周 {week_label}）"
        if mode == "lot"
        else "良率波动预警明细（月/周环比，period 制口径）"
    )
    with st.expander(title, expanded=True):
        if not records:
            st.caption("当前已无预警记录（数据可能已更新）。")
            return
        st.error(f"检测到 {len(records)} 条预警记录，请关注。")
        st.dataframe(pd.DataFrame(records), hide_index=True, width="stretch")

    render_alert_code_expanders(
        trend_records=records if mode == "trend" else None,
        lot_oos_records=records if mode == "lot" else None,
        warning_lines=bundle["warning_lines"],
        mwd_code_data=bundle["mwd_code_data"],
        lot_data=bundle["lot_data"],
        sheet_data=bundle["sheet_data"],
        mapping_data=bundle["mapping_data"],
        hotspot_scripts=bundle["hotspot_scripts"],
        product_code=prod_code,
        mapping_layout=bundle["mapping_layout"],
        memo_state_key="matrix_detail_yield_charts_memo",
        chart_key_prefix=f"{MATRIX_DETAIL_CHART_KEY_PREFIX}_yield",
        data_signature=memo_base,
    )


def _render_qtime_detail(
    bundle: Mapping[str, Any],
    *,
    row_key: str,
    prod_code: str,
    memo_base: str,
) -> None:
    from app.charts.indicator_domain.qtime.chart import build_qtime_figure
    from app.sections.indicator_domain.qtime.alert_center import (
        render_qtime_alert_center,
    )

    alerts_df = bundle["alerts_df"]
    details_df = bundle["details_df"]
    render_qtime_alert_center(alerts_df, total_lots=int(bundle["total_lots"]))

    if alerts_df.empty:
        return
    if details_df.empty:
        if not st.button("加载预警站点图像", key=f"matrix_qtime_charts_{prod_code}"):
            return
        try:
            # Optional plots use the original report flow only after an explicit
            # request, after the published alert table has already rendered.
            as_of = date.fromisoformat(bundle.get("reference_date", date.today().isoformat()))
            all_details, _ = load_all_product_qtime_monitoring(_resolve_db_manager(None), as_of)
            details_df = all_details.loc[all_details["prodcode"].astype(str).eq(str(prod_code))].copy()
        except Exception:
            logger.exception("Optional Q-Time alert charts unavailable: %s", prod_code)
            st.info("预警站点图像暂不可用，请稍后重试。")
            return
    alert_steps = alerts_df["step_desc"].dropna().unique()
    details_df = details_df.loc[details_df["step_desc"].isin(alert_steps)].copy()
    if details_df.empty:
        st.caption("预警站点暂无可绘制的 Q-Time 明细数据。")
        return

    groups = list(details_df.groupby("step_desc", sort=True))
    gate = RenderGate()
    for _, step_details in groups:
        gate.stage(
            partial(build_qtime_figure, step_details, title=str(prod_code))
        )
    figures = gate.collect_memoized(
        "matrix_detail_qtime_chart_memo",
        _detail_charts_signature(row_key, prod_code, alerts_df, memo_base),
    )
    for (step_desc, _), figure in zip(groups, figures):
        step_key = hashlib.sha256(str(step_desc).encode("utf-8")).hexdigest()[:16]
        with st.expander(str(step_desc), expanded=True):
            st.plotly_chart(
                figure,
                width="stretch",
                key=f"{MATRIX_DETAIL_CHART_KEY_PREFIX}_qtime_{prod_code}_{step_key}",
                config={"scrollZoom": False},
            )


def _render_detail_bundle(
    bundle: Mapping[str, Any],
    *,
    row_key: str,
    prod_code: str,
    week_label: str,
    step_desc_map: dict[str, str] | None,
    memo_base: str,
) -> None:
    kind = bundle.get("kind")
    if kind == 'published_snapshot':
        if bundle.get('state') == 'error':
            st.error('预警详情暂时无法读取，请更新对应报表后重试。')
            return
        alerts = bundle['alerts']
        if row_key == 'parts_oos':
            st.caption('该项为全厂共用备件状态，不按产品区分。')
            selected = st.session_state.get('alert_matrix_factories')
            if selected is not None:
                alerts = alerts.loc[alerts['厂别'].isin(selected)]
        if alerts.empty:
            st.success('当前范围未发现预警。')
        else:
            st.error(f'检测到 {len(alerts)} 条预警，请关注。')
            display = alerts.copy()
            if row_key.startswith('ijp_'):
                display['ratio'] = display['ratio'].map(lambda value: f'{value:.2%}')
                display['minimum'] = display['minimum'].map(lambda value: f'≥ {value:.0%}')
                display = display.rename(columns={
                    'region': '监控区域', 'productcode': '产品型号', 'line': '线体',
                    'printer': 'Printer', 'rs_code': 'CODE', 'period_start': '开始日期',
                    'period_end': '结束日期', 'ratio': '占比', 'minimum': '规格',
                })
            if row_key == 'parts_oos':
                for column in ('测量值', '寿命规格'):
                    if not pd.api.types.is_numeric_dtype(display[column]):
                        display[column] = display[column].astype('string')
            st.dataframe(display, hide_index=True, width='stretch')
    elif kind == "oos":
        _render_oos_detail(
            bundle,
            row_key=row_key,
            prod_code=prod_code,
            week_label=week_label,
            step_desc_map=step_desc_map,
            memo_base=memo_base,
        )
    elif kind in ("spc_cpk", "spc_cpm"):
        _render_spc_capability_detail(
            bundle,
            row_key=row_key,
            prod_code=prod_code,
            week_label=week_label,
            step_desc_map=step_desc_map,
            memo_base=memo_base,
            metric="cpm" if kind == "spc_cpm" else "cpk",
        )
    elif kind == "yield":
        _render_yield_detail(
            bundle, prod_code=prod_code, week_label=week_label, memo_base=memo_base,
        )
    elif kind == "qtime":
        _render_qtime_detail(
            bundle, row_key=row_key, prod_code=prod_code, memo_base=memo_base
        )
    else:
        st.caption("该行暂不支持详情查看。")


def _close_detail() -> None:
    st.session_state.pop(MATRIX_SELECTION_STATE_KEY, None)


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------
def render_alert_matrix_detail(
    payload: Mapping[str, Any],
    *,
    db_manager: Any = None,
    step_desc_map: dict[str, str] | None = None,
    loaders: Mapping[str, DetailLoader] | None = None,
) -> None:
    """按选中单元格懒加载并渲染详情；未选中时不产生任何详情计算。"""
    detail_key = st.session_state.get(MATRIX_SELECTION_STATE_KEY)
    if not detail_key:
        return

    row_key, _, prod_code = str(detail_key).partition("|")
    rows_by_key = {row["row_key"]: row for row in payload.get("rows", [])}
    row_meta = rows_by_key.get(row_key)
    cell = payload.get("cells", {}).get((row_key, prod_code))
    if row_meta is None or cell is None:
        return

    week = payload.get("reference_week", {})
    week_label = week.get("label", "")
    reference_date = date.fromisoformat(payload.get("reference_date") or week["end"])
    memo_base = f"{cell.get('cache_signature', '')}|{cell.get('computed_at', '')}"

    with st.container(border=True):
        title_column, close_column = st.columns([11, 1], vertical_alignment="center")
        title_column.markdown(
            f"**🔍 预警详情｜{prod_code} × {row_meta['display_name']}**"
            f"（{row_meta['time_scope']}）"
        )
        close_column.button(
            "✖",
            key="matrix_detail_close",
            help="关闭详情",
            on_click=_close_detail,
            width="stretch",
        )

        state = cell.get("state")
        if state == CELL_STATE_NO_DATA and (row_key in PUBLISHED_ALERT_ROWS or cell.get("message") == "当前暂无预警记录。"):
            st.caption('当前暂无预警记录。')
            return
        if state in (CELL_STATE_OK, CELL_STATE_NO_DATA):
            st.success(PARTS_OK_MESSAGE if row_key == 'parts_oos' else "该产品该项上一周期无预警（达标）。")
            return
        if state == CELL_STATE_ERROR:
            st.warning("数据加载失败，请稍后重试。")
            return
        if state != CELL_STATE_ALERT:
            st.caption(f"当前状态（{state}）无详情可查看。")
            return

        # 仅 🔴 单元格进入懒加载：loader 注册表在此才构建。
        if loaders is not None:
            active_loaders = dict(loaders)
        elif row_key in PUBLISHED_ALERT_ROWS:
            active_loaders = {row_key: partial(load_published_detail, row_key)}
        else:
            active_loaders = build_default_detail_loaders(db_manager)
        loader = active_loaders.get(row_key)
        if loader is None:
            st.caption("该行暂不支持详情查看。")
            return

        try:
            from app.sections.shared.alert_results import alert_result_signature
            memo_base += alert_result_signature(row_key, prod_code, reference_date)
            if row_key in PUBLISHED_ALERT_ROWS:
                memo_base += published_alert_signature(row_key, prod_code, reference_date)
            try:
                if row_key.startswith("yield_"):
                    memo_base = _yield_detail_signature(prod_code, memo_base)
                elif row_key in ("spc_cpk_trend", "spc_cpm_trend", "spc_oos"):
                    memo_base = _spc_detail_signature(prod_code, memo_base)
                elif row_key == "qtime_sheet_oos":
                    memo_base = f"{memo_base}|qtime-indicator-charts-v1"
            except Exception as exc:
                # Never drop a saved alert table because its optional chart version is unavailable.
                logger.warning("Chart version unavailable row=%s type=%s", row_key, type(exc).__name__)
                if loaders is None:
                    loader = partial(load_detail, row_key, charts=False)
                memo_base += "|without-charts"
            bundle = get_cached_matrix_detail(
                detail_key=str(detail_key),
                reference_date=reference_date,
                signature=memo_base,
                _loader=lambda: loader(prod_code, reference_date),
            )
        except Exception as exc:  # noqa: BLE001 - 详情级降级，不影响矩阵本体
            logger.warning("Matrix detail unavailable key=%s type=%s", detail_key, type(exc).__name__)
            st.error("预警详情加载失败，请稍后重试。")
            return

        _render_detail_bundle(
            bundle,
            row_key=row_key,
            prod_code=prod_code,
            week_label=week_label,
            step_desc_map=step_desc_map if step_desc_map is not None else bundle.get("step_desc_map"),
            memo_base=memo_base,
        )
