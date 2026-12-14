"""自动预警看板"产品 × 监控参数"矩阵 UI（PRD §4.2，Phase 4）。

- 后台四态保留，矩阵展示三态指示灯（no_data 显示为达标）；点击单元格仅把
  ``detail_key`` 写入 session_state，详情由 ``alert_matrix_detail`` 懒加载；
- 交互采用 st.button 网格（而非 dataframe 单元格选择）：按钮原生支持
  ``help`` tooltip（⬜ 悬浮查看失败原因），且 AppTest / Playwright 均可
  稳定定位点击，简单可靠；
- 矩阵区筛选条（监控类型/产品型号/厂别，key 前缀 ``alert_matrix_``）：
  产品切列、监控类型切行、厂别切单元格状态（``alert_factories`` 交集），
  全部为客户端切片，不重算 payload；不支持厂别细分的行保持原状态并在图例注明；
  筛选条由页面在模块 Expander 内常驻渲染（未加载也可先选条件），加载后
  经 ``filter_selection`` 透传给 section（widget key 只渲染一处）；
- 本模块只消费 payload dict，不参与 payload 计算（RenderGate 两阶段：
  计算集中在 ``get_cached_alert_matrix``，矩阵本体无图像、一次性渲染）；
- 矩阵不渲染内部标题（模块标题由页面 subheader 承担）；渲染面禁用
  st.info（2026-09-03 UI 优化轮次），空态提示用 st.caption 灰字；
- 矩阵整体加载失败降级为 warning 提示，不阻断页面其余部分。
"""

from __future__ import annotations

import logging
from itertools import groupby
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

import streamlit as st

from app.utils.admin_mode import is_admin_mode
from src.shared_kernel.config import ConfigLoader

from app.components.product_labels import get_product_label_formatter
from app.sections.inline_domain.monitor.alert_matrix_cache import get_cached_alert_matrix
from app.components.indicator_cache import bump_indicator_product_revision
from app.sections.inline_domain.monitor.alert_matrix_service import (
    CELL_STATE_ALERT,
    CELL_STATE_ERROR,
    CELL_STATE_NO_DATA,
    CELL_STATE_OK,
)

logger = logging.getLogger(__name__)

# 选中单元格的 session_state 键；alert_matrix_detail 按同一键读取（懒加载触发源）。
MATRIX_SELECTION_STATE_KEY = "alert_matrix_selected_cell"
PARTS_OK_MESSAGE = "当前范围内无超规备件（达标）。"

CELL_STATE_ICONS = {
    CELL_STATE_OK: "🟢",
    CELL_STATE_ALERT: "🔴",
    CELL_STATE_NO_DATA: "🟢",
    CELL_STATE_ERROR: "⬜",
}

_STATE_HELP = {
    CELL_STATE_OK: "达标：上一周期无预警",
    CELL_STATE_ALERT: "有预警：点击查看预警明细与图像",
    CELL_STATE_NO_DATA: "达标：上一周期无预警",
    CELL_STATE_ERROR: "加载失败",
}

MODULE_GROUP_LABELS = {
    "aoi_rs": "AOI_RS",
    "aoi_tt": "AOI_TT",
    "spc": "SPC",
    "ctq": "CTQ",
    "yield": "Yield",
    "qtime": "Q-Time",
    'ijp': 'IJP',
    'parts': '关键备件',
    'iqc': 'IQC',
}

# 矩阵区筛选条（与下方 render_monitor_control_panel 相同观感，widget key 独立前缀）。
# 三个维度全部客户端切片，不重算 payload。
MATRIX_FACTORY_OPTIONS: tuple[str, ...] = ("ARRAY", "OLED", "TP")
# 监控类型 → 矩阵行 module_group 分组（AOI 含 aoi_rs + aoi_tt；报废不适用矩阵，不提供）
_MATRIX_TYPE_GROUP_MAP: dict[str, tuple[str, ...] | None] = {
    "ALL": None,
    "SPC": ("spc",),
    "CTQ": ("ctq",),
    "AOI": ("aoi_rs", "aoi_tt"),
    "Yield": ("yield",),
    "Q-Time": ("qtime",),
    'IJP': ('ijp',),
    '关键备件': ('parts',),
    'IQC': ('iqc',),
}

_MATRIX_BUTTON_KEY_PREFIX = "matrix_cell"
_ROW_LABEL_WIDTH = 2.2


def _select_cell(detail_key: str) -> None:
    """st.button on_click 回调：仅记录选中单元格，不产生任何详情计算。"""
    st.session_state[MATRIX_SELECTION_STATE_KEY] = detail_key


def _cell_help(cell: Mapping[str, str], row_key: str = "") -> str:
    """单元格 tooltip：状态说明 +（如有）降级原因，⬜ 的 message 在此可见。"""
    state = cell.get("state", CELL_STATE_ERROR)
    if row_key == "parts_oos" and state == CELL_STATE_OK:
        return PARTS_OK_MESSAGE
    if state == CELL_STATE_NO_DATA:
        if cell.get('message') == '当前暂无预警记录。':
            return '当前暂无预警记录。'
        return _STATE_HELP[CELL_STATE_OK]
    if state == CELL_STATE_ERROR:
        return "数据加载失败，请稍后重试。"
    message = (cell.get("message") or "").strip()
    base = _STATE_HELP.get(state, str(state))
    return f"{base}：{message}" if message else base


def matrix_cell_button_key(row_key: str, prod_code: str) -> str:
    """单元格按钮 key（测试与 E2E 定位锚点）。"""
    return f"{_MATRIX_BUTTON_KEY_PREFIX}_{row_key}_{prod_code}"


def render_alert_matrix_filter_bar(
    products: Sequence[str],
    *,
    action_renderer=None,
) -> tuple[str, list[str], list[str]]:
    """矩阵筛选条：监控类型（切行）+ 产品型号（切列）+ 厂别（切单元格状态）。

    与 ``render_monitor_control_panel`` 相同观感；widget key 用 ``alert_matrix_``
    前缀，与下方控制台不冲突；全部为客户端切片，不重算 payload。

    ``action_renderer``（2026-09-03 UI 优化轮次）：操作按钮（加载/收起矩阵）
    渲染回调，渲染在筛选三件套同行的最右列（参照 Q-Time 页同行布局：产品
    型号列最宽、按钮列窄、底对齐）；缺省时保持三列旧布局。

    常驻渲染：由页面在模块 Expander 内调用一次（未加载时也可先选条件）；
    选择存 session_state（widget key），加载后由
    ``render_alert_matrix_section(filter_selection=...)`` 按同一选择切片——
    section 此时不再渲染筛选条，避免 widget key 重复。
    """
    if action_renderer is not None:
        columns = st.columns([1.0, 2.6, 1.6, 0.8], vertical_alignment="bottom")
    else:
        columns = st.columns(3)
    type_column, product_column, factory_column = columns[0], columns[1], columns[2]
    with type_column:
        monitor_type = st.selectbox(
            "监控类型",
            options=list(_MATRIX_TYPE_GROUP_MAP),
            index=0,
            key="alert_matrix_data_type",
            help="按监控类型筛选矩阵行：AOI 含 AOI_RS/AOI_TT 两行；报废不适用于矩阵。",
        )
    with product_column:
        selected_products = st.multiselect(
            "产品型号",
            options=list(products),
            default=list(products),
            key="alert_matrix_products",
            format_func=get_product_label_formatter(),
        )
    with factory_column:
        selected_factories = st.multiselect(
            "厂别",
            options=list(MATRIX_FACTORY_OPTIONS),
            default=list(MATRIX_FACTORY_OPTIONS),
            key="alert_matrix_factories",
            help="按预警记录涉及的厂别切片单元格状态（不重算数据）。",
        )
    if action_renderer is not None:
        with columns[3]:
            action_renderer()
    return str(monitor_type), list(selected_products), list(selected_factories)


def _effective_cell_state(
    row: Mapping[str, Any],
    cell: Mapping[str, Any],
    selected_factories: set[str],
) -> str:
    """厂别客户端切片：alert 单元格 = 选中厂别与 alert_factories 交集非空。

    不支持厂别细分的行（``factory_filter_supported=False``）或无厂别信息的
    单元格（旧缓存 payload / 记录缺列）保持原状态。
    """
    state = str(cell.get("state", CELL_STATE_ERROR))
    # 展示口径：后台 no_data 原值保留，前端统一视作达标。
    if state == CELL_STATE_NO_DATA:
        return CELL_STATE_OK
    if state != CELL_STATE_ALERT or not row.get("factory_filter_supported", True):
        return state
    alert_factories = {
        str(factory).strip().upper() for factory in cell.get("alert_factories", [])
    }
    if not alert_factories:
        return state
    return CELL_STATE_ALERT if alert_factories & selected_factories else CELL_STATE_OK


def _render_legend(rows: Sequence[Mapping[str, Any]], week: Mapping[str, str]) -> None:
    st.caption(
        "🟢 达标（无预警）｜🔴 有预警（点击查看详情）｜⬜ 加载失败（悬停查看原因）"
    )
    iso_scope_note = (
        f"上一 ISO 周（{week.get('start', '?')} ~ {week.get('end', '?')}，不含本周）"
    )
    # period 制行（yield 良率波动）时间口径不同，图例中逐行注明（PRD §3.1-2）。
    other_scopes = "；".join(
        f"「{row['display_name']}」{row['time_scope']}"
        for row in rows
        if row.get("time_scope") and row["time_scope"] != "上一 ISO 周"
    )
    caption = f"时间口径：{iso_scope_note}"
    if other_scopes:
        caption += f"；{other_scopes}"
    # 无厂别信息的行：厂别筛选时保持原状态，图例注明
    unsupported = "、".join(
        f"「{row.get('display_name') or row.get('row_key', '')}」"
        for row in rows
        if not row.get("factory_filter_supported", True)
    )
    if unsupported:
        caption += f"；{unsupported}不支持厂别细分（厂别筛选时保持原状态）"
    st.caption(caption)


def render_alert_matrix_section(
    payload: Mapping[str, Any],
    *,
    filter_selection: tuple[str, list[str], list[str]] | None = None,
) -> None:
    """渲染矩阵筛选条、图例与三态按钮网格。点击仅写 session_state，不产生计算。

    筛选条三个维度均为客户端切片：产品切列、监控类型切行（按 module_group）、
    厂别切单元格状态（alert_factories 交集）；payload 不重算。

    ``filter_selection``：页面常驻筛选条的选择（监控类型, 产品列表, 厂别列表）。
    传入时 section 不再渲染筛选条（widget key 只此一处）；缺省时 section
    自行渲染（测试/独立使用场景）。

    矩阵不渲染内部标题（模块标题由页面 subheader 承担）；渲染面禁用 st.info
    提醒条（2026-09-03 UI 优化轮次），空态提示一律用 st.caption 灰字。
    """
    products = list(payload.get("products", []))
    rows = list(payload.get("rows", []))
    cells = payload.get("cells", {})
    week = payload.get("reference_week", {})

    if not products or not rows:
        st.caption("预警矩阵暂无可展示的数据。")
        return

    if filter_selection is None:
        filter_selection = render_alert_matrix_filter_bar(products)
    monitor_type, selected_products, selected_factories = filter_selection
    selected_product_set = set(selected_products)
    visible_products = [prod for prod in products if prod in selected_product_set]
    allowed_groups = _MATRIX_TYPE_GROUP_MAP.get(monitor_type)
    visible_rows = [
        row
        for row in rows
        if allowed_groups is None or str(row.get("module_group", "")) in allowed_groups
    ]
    selected_factory_set = {
        str(factory).strip().upper() for factory in selected_factories
    }

    if not visible_products:
        st.caption("请至少选择一个产品型号。")
        return
    if not visible_rows:
        st.caption("当前监控类型下矩阵无可展示的行。")
        return

    _render_legend(visible_rows, week)

    column_widths = [_ROW_LABEL_WIDTH] + [1.0] * len(visible_products)
    header_columns = st.columns(column_widths, gap="small", vertical_alignment="center")
    header_columns[0].markdown("**监控参数**")
    for column, prod_code in zip(header_columns[1:], visible_products):
        column.markdown(f"**{prod_code}**", text_alignment="center")

    for group, group_rows in groupby(visible_rows, key=lambda row: str(row.get("module_group", ""))):
        with st.container(border=True, gap="small", key=f"matrix_group_{group}"):
            st.caption(MODULE_GROUP_LABELS.get(group, group))
            _render_matrix_rows(group_rows, visible_products, column_widths, cells, selected_factory_set)


def _render_matrix_rows(
    rows: Iterable[Mapping[str, Any]],
    products: Sequence[str],
    column_widths: Sequence[float],
    cells: Mapping[tuple[str, str], Mapping[str, Any]],
    selected_factories: set[str],
) -> None:
    """Compact native button rows; keep stable keys and lazy detail callbacks."""
    for row in rows:
        line_columns = st.columns(column_widths, gap="small", vertical_alignment="center")
        line_columns[0].markdown(str(row.get("display_name") or row.get("row_key", "")))
        row_key = str(row.get("row_key", ""))
        for column, prod_code in zip(line_columns[1:], products):
            cell = cells.get((row_key, prod_code))
            if cell is None:
                continue
            state = _effective_cell_state(row, cell, selected_factories)
            detail_key = cell.get("detail_key") or f"{row_key}|{prod_code}"
            column.button(
                CELL_STATE_ICONS.get(state, CELL_STATE_ICONS[CELL_STATE_ERROR]),
                key=matrix_cell_button_key(row_key, prod_code),
                help=_cell_help(cell if state == cell.get("state") or cell.get('state') == CELL_STATE_NO_DATA
                                else {"state": state}, row_key),
                on_click=_select_cell,
                args=(detail_key,),
                width="stretch",
            )


def render_alert_matrix_board(
    *,
    db_manager: Any = None,
    step_desc_map: dict[str, str] | None = None,
    detail_loaders: Mapping[str, Any] | None = None,
    filter_selection: tuple[str, list[str], list[str]] | None = None,
    show_refresh_controls: bool = True,
) -> None:
    """页首矩阵区入口：拼装独立单元格缓存，再按选中单元格懒加载详情。

    ``filter_selection`` 为页面常驻筛选条的选择，透传给 section 做客户端切片；
    缺省时 section 自行渲染筛选条（测试/独立使用场景）。

    矩阵整体失败（如签名采集异常）降级为 warning 提示（加载失败属错误类，
    必须可见），不阻断页面其余部分。
    """
    if show_refresh_controls:
        render_matrix_refresh_controls()
    try:
        with st.spinner("正在加载预警矩阵..."):
            payload = get_cached_alert_matrix()
    except Exception as exc:  # noqa: BLE001 - 矩阵区整体降级是契约要求
        logger.exception("[alert-matrix] 矩阵 payload 加载失败: %s", exc)
        st.warning("预警矩阵暂时不可用，请稍后重试。")
        return

    from app.manager.compliance_manager import apply_matrix_compliance, load_matrix_config

    st.button(
        "更新显示", key="matrix_refresh_display",
    )
    try:
        payload = apply_matrix_compliance(payload, load_matrix_config())
    except Exception:
        logger.exception("[alert-matrix] 显示修饰配置读取失败")
        st.warning("显示配置加载失败，请稍后重试。")
        return

    render_alert_matrix_section(payload, filter_selection=filter_selection)

    if is_admin_mode(st.query_params):
        st.dataframe([
            {"指标": row, "产品": product, "刷新标识": cell.get("cache_revision", ""),
             "状态计算时间": cell.get("computed_at", "")}
            for (row, product), cell in payload.get("cells", {}).items()
        ], hide_index=True, width="stretch")

    # 延迟导入：详情模块汇集各域渲染依赖，仅在矩阵渲染时才引入。
    from app.sections.inline_domain.monitor.alert_matrix_detail import (
        render_alert_matrix_detail,
    )

    render_alert_matrix_detail(
        payload,
        db_manager=db_manager,
        step_desc_map=step_desc_map,
        loaders=detail_loaders,
    )


def _refresh_matrix(indicator: str, product: str, refresh_data: bool) -> None:
    if not is_admin_mode(st.query_params):
        return
    try:
        if refresh_data:
            from app.sections.inline_domain.monitor.refresh_controls import clear_cpk_source_cache
            from src.inline_domain.infrastructure.monitor.excel_alarm_store import clear_alarm_workbook_cache
            from src.inline_domain.infrastructure.shared.resource_paths import scope_decoration_path

            from app.sections.shared.alert_results import INLINE_OOS_ROWS
            from app.sections.inline_domain.monitor.published_alert_snapshots import (
                PUBLISHED_ALERT_ROWS, clear_published_snapshot,
            )
            if indicator in PUBLISHED_ALERT_ROWS:
                clear_published_snapshot(indicator)
            elif indicator in ("spc_cpk_trend", "spc_cpm_trend"):
                clear_cpk_source_cache()
            elif indicator in ("yield_lot_oos", "yield_trend_fluctuation"):
                from src.yield_domain.infrastructure.alert_result_workbooks import clear_yield_alert_workbook
                key = "lot_oos_results" if indicator == "yield_lot_oos" else "trend_alert_results"
                clear_yield_alert_workbook(ConfigLoader.get_domain_resource_path("yield_domain", key))
            elif indicator in INLINE_OOS_ROWS:
                clear_alarm_workbook_cache(scope_decoration_path(indicator.removesuffix("_oos")))
        bump_indicator_product_revision(indicator, product)
    except Exception:
        logger.exception("Matrix refresh failed: %s/%s", indicator, product)
        st.error("刷新失败，请检查源文件与缓存目录是否可访问后重试。")
        return
    st.session_state.pop(MATRIX_SELECTION_STATE_KEY, None)
    if refresh_data:
        st.session_state["alert_matrix_board_loaded"] = True
    else:
        st.session_state.pop("alert_matrix_board_loaded", None)
        st.toast("所选指标缓存已失效；点击查询重新加载，普通界面同步生效。")


def render_matrix_refresh_controls() -> None:
    """Manual refresh is explicitly targeted and visible only in admin mode."""
    if not is_admin_mode(st.query_params):
        return
    from app.sections.inline_domain.monitor.alert_matrix_service import MATRIX_ROWS

    with st.expander("指标刷新管理（管理员）", expanded=False):
        names = {row.row_key: row.display_name for row in MATRIX_ROWS}
        indicator_column, product_column, action_column = st.columns(
            [2, 2, 2], vertical_alignment="bottom",
        )
        with indicator_column:
            indicator = st.selectbox("刷新指标", list(names), format_func=names.get, key="matrix_refresh_indicator")
        with product_column:
            product = st.selectbox(
                "刷新产品", ConfigLoader.get_enabled_products(), key="matrix_refresh_product",
                format_func=get_product_label_formatter(),
            )
        with action_column:
            with st.container(horizontal=True):
                st.button(
                    "刷新缓存", key="matrix_refresh_cell",
                    on_click=_refresh_matrix, args=(indicator, product, False),
                )
                st.button(
                    "刷新数据", key="matrix_refresh_data",
                    on_click=_refresh_matrix, args=(indicator, product, True),
                    help="重新读取所选指标的当前输入并更新矩阵；源数据由对应业务模块维护。",
                )
        st.caption("普通界面与开发者界面共用计算缓存；无需先查询即可刷新。")
        st.caption("仅刷新所选指标 × 产品；其他单元格及底层共享原始快照保持复用。")
