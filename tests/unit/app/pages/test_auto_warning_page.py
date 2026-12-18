"""自动预警矩阵与超规/CPK 独立页面的门控和组合回归测试。

- 超规/CPK 页面共享页头刷新缓存，各子看板保留独立刷新数据入口；
- 「超规片自动预警」区查询门控：未点击「查询」不执行签名预算与数据加载，
  点击后才执行（monkeypatch 计数）；
- 模块化结构：历史看板各模块的 st.expander 默认折叠；AOI_RS 仅管理员显示；
- CPK 独立查询门控保留；未查询时不读取 Excel 或数据库；
- 矩阵筛选条常驻模块 Expander（未加载也渲染，且只渲染一处），加载后
  由 render_alert_matrix_board 按同一选择切片（filter_selection 透传）。

bare 模式运行页面脚本（runpy），重依赖全部 monkeypatch 替换；页面门控交互
语义本身由 tests/unit/app/sections/monitor/test_monitor_query_gate.py 覆盖。
"""

from contextlib import nullcontext
from datetime import datetime
from pathlib import Path
import runpy
import sys
import types
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

# monitor_dashboard 的第三方组件在 bare 模式下无法真实注册，沿用
# test_monitor_dashboard_type_rollup.py 的 stub 惯例。
streamlit_echarts_stub = types.ModuleType("streamlit_echarts")
streamlit_echarts_stub.st_echarts = lambda *args, **kwargs: None
streamlit_echarts_stub.JsCode = lambda code: code
sys.modules.setdefault("streamlit_echarts", streamlit_echarts_stub)

st_aggrid_stub = types.ModuleType("st_aggrid")
st_aggrid_stub.AgGrid = lambda *args, **kwargs: {}
st_aggrid_stub.GridOptionsBuilder = object
st_aggrid_stub.GridUpdateMode = types.SimpleNamespace(SELECTION_CHANGED="SELECTION_CHANGED")
st_aggrid_stub.DataReturnMode = types.SimpleNamespace()
st_aggrid_stub.JsCode = lambda code: code
sys.modules.setdefault("st_aggrid", st_aggrid_stub)

import streamlit as st

from app.components import page_header
from app.manager import compliance_manager
from app.manager.session_manager import SessionManager
from app.sections.alert_domain.matrix import alert_matrix
from app.sections.inline_domain.monitor import (
    monitor_dashboard,
    ooc_decision_admin,
)
from app.sections.alert_domain.history import oos_monitor_dashboard
from app.utils import step_labels
from app.utils.app_setup import AppSetup
from src.inline_domain.application.monitor.service import MonitorAnalysisService
from src.alert_domain.application.history.oos_monitor_service import OosMonitorService
from src.inline_domain.application.shared.oos_history_service import OosHistoryService
from src.inline_domain.application.shared import decision_signature
from src.inline_domain import composition
from src.alert_domain import composition as alert_composition
from src.shared_kernel.infrastructure import db_handler

MATRIX_PAGE_PATH = Path(__file__).parents[4] / "app/pages/自动预警看板.py"
PAGE_PATH = Path(__file__).parents[4] / "app/pages/历史预警看板.py"
QUERY_BUTTON_KEY = "btn_monitor_query_submit"
MATRIX_FILTER_KEYS = (
    "alert_matrix_data_type",
    "alert_matrix_products",
    "alert_matrix_factories",
)


def _stub_page_dependencies(monkeypatch, clicked_keys: frozenset = frozenset()) -> dict:
    from app.sections.alert_domain.history import oos_monitor_panel
    from app.sections.alert_domain.capability import cpk_monitor_dashboard, cpm_monitor_dashboard
    from app.sections.inline_domain.monitor import aoi_rs_monitor_dashboard
    for module, name in (
        (oos_monitor_panel, "render_oos_monitor_panel"),
        (cpk_monitor_dashboard, "render_cpk_monitor_section"),
        (cpm_monitor_dashboard, "render_cpm_monitor_section"),
        (aoi_rs_monitor_dashboard, "render_aoi_rs_monitor_section"),
    ):
        function = getattr(module, name)
        monkeypatch.setattr(module, name, getattr(function, "__wrapped__", function))
    # Import with the real decorator before stubbing page-local fragments, so
    # running this file alone cannot leave undecorated components in sys.modules.
    from app.sections.yield_domain import all_product_board

    monkeypatch.setattr(all_product_board, "render_all_product_yield_board", lambda: None)
    # These layout probes run without a ScriptRunContext. Execute page-local
    # fragment bodies directly; browser tests cover actual rerun isolation.
    monkeypatch.setattr(st, "fragment", lambda func: func)
    st.cache_data.clear()
    from src.alert_domain.infrastructure.matrix import snapshot as alert_matrix_snapshot
    monkeypatch.setattr(alert_matrix_snapshot, "has_daily_matrix_snapshot", lambda: False)
    trackers = {
        "header_kwargs": {},
        "load_calls": [],
        "decision_calls": [],
        "subheaders": [],
        "expanders": [],
        "infos": [],
        "buttons": [],
        "selectboxes": [],
        "multiselects": [],
        "columns": [],
        "widget_events": [],
        "matrix_board_calls": [],
        "refresh_status_calls": [],
        "ooc_admin_calls": [],
        "db_calls": [],
        "source_signature_calls": [],
    }
    active_config = SimpleNamespace(
        data_source=SimpleNamespace(product_code="M626"),
    )

    # UI 优化轮次结构探针：记录模块标题 / Expander / 残留的 st.info / 按钮与
    # 筛选 widget（key），用于断言筛选条常驻与渲染次数
    monkeypatch.setattr(
        "streamlit.subheader",
        lambda label, *args, **kwargs: trackers["subheaders"].append(label),
    )

    def _fake_expander(label, *args, **kwargs):
        trackers["expanders"].append({"label": label, **kwargs})
        return nullcontext()

    monkeypatch.setattr("streamlit.expander", _fake_expander)
    monkeypatch.setattr(
        "streamlit.info",
        lambda *args, **kwargs: trackers["infos"].append(args[0] if args else ""),
    )

    real_button = st.button

    def _fake_button(*args, **kwargs):
        key = kwargs.get("key")
        trackers["buttons"].append(
            {"label": args[0] if args else kwargs.get("label"), "key": key}
        )
        trackers["widget_events"].append(("button", key))
        if key in clicked_keys:
            # 模拟 Streamlit 真实行为：点击时先执行 on_click 回调再返回 True
            on_click = kwargs.get("on_click")
            if callable(on_click):
                on_click(*kwargs.get("args", ()))
            return True
        return real_button(*args, **kwargs)

    monkeypatch.setattr("streamlit.button", _fake_button)

    real_selectbox = st.selectbox

    def _fake_selectbox(*args, **kwargs):
        trackers["selectboxes"].append(kwargs.get("key"))
        trackers["widget_events"].append(("selectbox", kwargs.get("key")))
        return real_selectbox(*args, **kwargs)

    monkeypatch.setattr("streamlit.selectbox", _fake_selectbox)

    real_multiselect = st.multiselect

    def _fake_multiselect(*args, **kwargs):
        trackers["multiselects"].append(kwargs.get("key"))
        trackers["widget_events"].append(("multiselect", kwargs.get("key")))
        return real_multiselect(*args, **kwargs)

    monkeypatch.setattr("streamlit.multiselect", _fake_multiselect)

    real_columns = st.columns

    def _fake_columns(spec, *args, **kwargs):
        trackers["columns"].append({"spec": spec, **kwargs})
        return real_columns(spec, *args, **kwargs)

    monkeypatch.setattr("streamlit.columns", _fake_columns)

    # 矩阵本体加载替换为记录器，避免真实 payload 计算；筛选条常驻由页面渲染
    monkeypatch.setattr(
        alert_matrix,
        "render_alert_matrix_board",
        lambda **kwargs: trackers["matrix_board_calls"].append(kwargs),
    )

    monkeypatch.setattr(AppSetup, "initialize_app", staticmethod(lambda: None))
    monkeypatch.setattr(
        SessionManager,
        "get_active_config",
        staticmethod(lambda: active_config),
    )
    monkeypatch.setattr(db_handler, "DatabaseManager", lambda: trackers["db_calls"].append(True) or object())
    monkeypatch.setattr(step_labels, "get_cached_step_description_map", lambda db: {})
    monkeypatch.setattr(
        MonitorAnalysisService,
        "get_time_window",
        staticmethod(lambda: (datetime(2026, 6, 1), datetime(2026, 9, 2))),
    )
    monkeypatch.setattr(
        MonitorAnalysisService,
        "safe_refresh_snapshots",
        staticmethod(lambda *args, **kwargs: True),
    )

    def _fake_dashboard_data(**kwargs):
        trackers["load_calls"].append(kwargs)
        return SimpleNamespace(
            detail_df=pd.DataFrame(),
            global_summary_df=pd.DataFrame(),
            station_detail_df=pd.DataFrame(),
        )

    monkeypatch.setattr(
        MonitorAnalysisService, "get_monitor_dashboard_data", _fake_dashboard_data
    )
    monkeypatch.setattr(
        OosHistoryService,
        "source_signature",
        lambda self, products, scopes: "oos-history-signature",
    )

    def _signature(products, scopes):
        trackers["source_signature_calls"].append((products, scopes))
        return "excel-signature"

    reader = SimpleNamespace(source_signature=_signature)
    monkeypatch.setattr(composition, "build_oos_history_service", lambda: reader)
    monkeypatch.setattr(composition, "build_ooc_history_service", lambda: reader)
    monkeypatch.setattr(alert_composition, "build_monitor_summary_workbook_service", lambda: SimpleNamespace(source_signature=lambda: "summary-excel"))

    def _forbidden(*args, **kwargs):
        raise AssertionError("The warning page must not construct a live raw-data source")

    monkeypatch.setattr(composition, "build_live_monitor_source", _forbidden)
    monkeypatch.setattr(composition, "build_live_throughput_reader", _forbidden)

    def _fake_oos_dashboard(self, **kwargs):
        trackers["load_calls"].append(kwargs)
        return SimpleNamespace(
            detail_df=pd.DataFrame(),
            summary_df=pd.DataFrame(),
            trend_df=pd.DataFrame(),
            station_df=pd.DataFrame(),
            refresh_status_df=pd.DataFrame(),
            period_summary_df=pd.DataFrame(),
        )

    monkeypatch.setattr(OosMonitorService, "build_dashboard", _fake_oos_dashboard)
    monkeypatch.setattr(
        decision_signature,
        "get_scope_decision_signature",
        lambda scope, prod: trackers["decision_calls"].append((scope, prod)) or "sig",
    )
    monkeypatch.setattr(
        compliance_manager, "get_compliance_file_signature", lambda: "compliance-sig"
    )
    monkeypatch.setattr(
        page_header,
        "render_page_header",
        lambda **kwargs: trackers["header_kwargs"].update(kwargs),
    )
    # 门控放行后的渲染积木替换为 no-op，本测试只关心门控与加载时机
    monkeypatch.setattr(monitor_dashboard, "render_monitor_summary_chart", lambda *a, **k: None)
    monkeypatch.setattr(monitor_dashboard, "render_station_top10_section", lambda *a, **k: None)
    monkeypatch.setattr(monitor_dashboard, "render_alarm_detail_tables", lambda *a, **k: None)
    monkeypatch.setattr(oos_monitor_dashboard, "render_oos_monitor_results", lambda *a, **k: None)
    monkeypatch.setattr(
        oos_monitor_dashboard,
        "render_oos_refresh_status",
        lambda *args, **kwargs: trackers["refresh_status_calls"].append((args, kwargs)),
    )
    monkeypatch.setattr(
        ooc_decision_admin,
        "render_ooc_decision_admin",
        lambda *args, **kwargs: trackers["ooc_admin_calls"].append((args, kwargs)),
    )
    return trackers


def _run_page() -> None:
    """Exercise both independent routes for the existing cross-board assertions."""
    runpy.run_path(str(MATRIX_PAGE_PATH), run_name="__main__")
    runpy.run_path(str(PAGE_PATH), run_name="__main__")


def _assert_warning_header(trackers: dict) -> None:
    header = trackers["header_kwargs"]
    assert header["title"] == "历史预警看板"
    assert header["show_product_filter"] is False
    assert header["show_data_refresh"] is False
    assert {func.__name__ for func in header["cached_funcs"]} == {
        "get_cached_query_window", "get_cached_oos_monitor_payload", "read_cached_alarm_workbook",
    }


def _assert_module_structure(trackers: dict) -> None:
    """历史模块默认折叠，AOI_RS 仅在管理员模式渲染。"""
    assert trackers["infos"] == []
    titles = [
        "🚦 全指标预警看板", "⚠️ 异常片预警看板", "📊 CPK达标率趋势图", "📊 CPM达标率趋势图",
    ]
    if st.query_params.get("admin") in {"true", "ture"}:
        titles.append("📋 AOI_RS监控看板")
    assert trackers["subheaders"] == titles
    module_expanders = [
        item for item in trackers["expanders"] if item["label"] in {
            "Inline超规预警", "CPK 筛选条件", "CPM 筛选条件", "AOI_RS 周期密度",
        }
    ]
    assert len(module_expanders) == len(titles) - 1
    assert all(item["expanded"] is False for item in module_expanders)
    # subheader 与 expander 文案不重复堆砌
    for item, title in zip(module_expanders, titles[1:]):
        assert item["label"] != title


def _assert_row_layout(trackers: dict, matrix_button_key: str) -> None:
    """筛选与操作按钮同行（Phase 11）：两处 4 列布局、底对齐、按钮最右。"""
    four_col_rows = [
        c
        for c in trackers["columns"]
        if c["spec"] == [1.0, 2.6, 1.6, 0.8]
    ]
    assert len(four_col_rows) == 2, trackers["columns"]
    assert all(c.get("vertical_alignment") == "bottom" for c in four_col_rows)

    events = trackers["widget_events"]

    def _assert_consecutive(expected: list) -> None:
        for start in range(len(events) - len(expected) + 1):
            if events[start : start + len(expected)] == expected:
                return
        raise AssertionError(f"未找到连续同行 widget 序列 {expected}，实际: {events}")

    # 模块一：监控类型/产品型号/厂别 + 矩阵操作按钮（最右）
    _assert_consecutive(
        [
            ("selectbox", "alert_matrix_data_type"),
            ("multiselect", "alert_matrix_products"),
            ("multiselect", "alert_matrix_factories"),
            ("button", matrix_button_key),
        ]
    )
    # 模块二：监控类型/产品型号/厂别 + 查询按钮（最右）
    _assert_consecutive(
        [
            ("selectbox", "spc_data_type_filter"),
            ("multiselect", "monitor_products"),
            ("multiselect", "monitor_factories"),
            ("button", "btn_monitor_query_submit"),
        ]
    )


def _matrix_filter_keys(trackers: dict) -> list:
    """页面实际渲染的 alert_matrix_ 筛选 widget key（按渲染顺序）。"""
    return [
        key
        for key in trackers["selectboxes"] + trackers["multiselects"]
        if key in MATRIX_FILTER_KEYS
    ]


def test_page_hides_header_product_filter_and_gates_data_loading(monkeypatch) -> None:
    trackers = _stub_page_dependencies(monkeypatch)
    st.session_state.pop("monitor_query_signature", None)
    st.session_state.pop("alert_matrix_board_loaded", None)

    _run_page()

    _assert_warning_header(trackers)
    _assert_module_structure(trackers)
    # 未点击「查询」：签名预算与数据加载都不执行
    assert trackers["load_calls"] == []
    assert trackers["db_calls"] == []
    assert trackers["source_signature_calls"] == []
    assert trackers["decision_calls"] == []
    # 筛选条常驻：未加载时也渲染（且只渲染一处），与加载按钮同处一行
    assert _matrix_filter_keys(trackers) == list(MATRIX_FILTER_KEYS)
    assert trackers["matrix_board_calls"] == []
    button_keys = [b["key"] for b in trackers["buttons"]]
    assert "btn_load_alert_matrix" in button_keys
    assert "btn_collapse_alert_matrix" not in button_keys
    _assert_row_layout(trackers, "btn_load_alert_matrix")


def test_query_window_retains_the_previous_year_part_of_current_week(monkeypatch) -> None:
    _stub_page_dependencies(monkeypatch)
    st.session_state.pop("monitor_query_signature", None)
    st.session_state.pop("alert_matrix_board_loaded", None)
    page = runpy.run_path(str(PAGE_PATH), run_name="__main__")

    assert page["get_cached_query_window"]("2027-01-01") == (
        "2026-12-28", "2027-01-01"
    )


def test_query_window_advances_at_midnight_without_clearing_cache(monkeypatch) -> None:
    _stub_page_dependencies(monkeypatch)
    st.session_state.pop("monitor_query_signature", None)
    st.session_state.pop("alert_matrix_board_loaded", None)
    page = runpy.run_path(str(PAGE_PATH), run_name="__main__")
    window = page["get_cached_query_window"]

    assert window("2027-01-03") == ("2026-12-28", "2027-01-03")
    assert window("2027-01-04") == ("2027-01-01", "2027-01-04")


def test_page_loads_data_after_query_submitted(monkeypatch) -> None:
    trackers = _stub_page_dependencies(monkeypatch, clicked_keys={QUERY_BUTTON_KEY})
    st.session_state.pop("monitor_query_signature", None)
    st.session_state.pop("alert_matrix_board_loaded", None)

    _run_page()

    _assert_warning_header(trackers)
    _assert_module_structure(trackers)
    # 点击「查询」：直接读取四类共享 OOS 历史，不再执行旧决策签名预算/全量计算。
    assert trackers["decision_calls"] == []
    assert len(trackers["load_calls"]) == 1
    assert trackers["db_calls"] == []
    assert len(trackers["source_signature_calls"]) == 2
    assert trackers["load_calls"][0]["scopes"] == ("spc", "ctq", "aoi_tt", "aoi_rs")
    assert trackers["refresh_status_calls"] == []


def test_refresh_status_is_rendered_only_for_admin_query_param(monkeypatch) -> None:
    st.query_params.clear()
    st.query_params["admin"] = "true"
    trackers = _stub_page_dependencies(monkeypatch, clicked_keys={QUERY_BUTTON_KEY})
    st.session_state.pop("monitor_query_signature", None)

    try:
        _run_page()
    finally:
        st.query_params.clear()

    assert len(trackers["load_calls"]) == 1
    assert len(trackers["refresh_status_calls"]) == 1
    # The old ledger editor cannot modify the now-authoritative product Flag sheet.
    assert trackers["ooc_admin_calls"] == []


def test_each_board_has_admin_only_refresh_controls(monkeypatch) -> None:
    st.session_state.clear()
    st.query_params.clear()
    trackers = _stub_page_dependencies(monkeypatch)
    _run_page()
    assert not any("刷新" in item["label"] for item in trackers["buttons"])

    st.query_params["admin"] = "true"
    trackers["buttons"].clear()
    try:
        _run_page()
    finally:
        st.query_params.clear()
    buttons = {item["key"]: item["label"] for item in trackers["buttons"]}
    assert buttons["matrix_refresh_cell"] == "刷新缓存"
    assert buttons["matrix_refresh_data"] == "刷新数据"
    for board in ("oos_monitor", "cpk_monitor", "cpm_monitor", "aoi_rs_monitor"):
        assert f"{board}_refresh_cache" not in buttons
        assert buttons[f"{board}_refresh_data"] == "刷新数据"


@pytest.mark.parametrize("admin", [False, True])
def test_shared_header_cache_refresh_clears_all_board_queries(monkeypatch, admin) -> None:
    from app.utils import reloader
    from src.inline_domain.infrastructure.monitor import excel_alarm_store

    real_header = page_header.render_page_header
    st.session_state.clear()
    st.query_params.clear()
    if admin:
        st.query_params["admin"] = "true"
    cache_key = "btn_clear_历史预警看板"
    trackers = _stub_page_dependencies(monkeypatch, clicked_keys={cache_key} if admin else frozenset())
    monkeypatch.setattr(page_header, "render_page_header", real_header)
    monkeypatch.setattr(page_header, "detect_project_changes", lambda: False)
    monkeypatch.setattr(reloader, "deep_reload_modules", lambda: None)
    monkeypatch.setattr(SessionManager, "load_and_set_config", lambda product: None)
    clear_workbooks = Mock()
    monkeypatch.setattr(excel_alarm_store.read_cached_alarm_workbook, "clear", clear_workbooks)
    if admin:
        st.session_state["monitor_query_signature"] = "old-oos"
        st.session_state["cpk_monitor_query_signature"] = "old-cpk"
        st.session_state["cpm_monitor_query_signature"] = "old-cpm"
        st.session_state["aoi_rs_monitor_query_signature"] = "old-rs"
        st.session_state["aoi_rs_monitor_payload"] = {"tables": {}}
    try:
        runpy.run_path(str(PAGE_PATH), run_name="__main__")
        cache_buttons = [button for button in trackers["buttons"] if "刷新缓存" in button["label"]]
        assert len(cache_buttons) == int(admin)
        assert not any(button["key"] in {
            "oos_monitor_refresh_cache", "cpk_monitor_refresh_cache", "cpm_monitor_refresh_cache",
        } for button in trackers["buttons"])
        assert "monitor_query_signature" not in st.session_state
        assert "cpk_monitor_query_signature" not in st.session_state
        assert "cpm_monitor_query_signature" not in st.session_state
        assert "aoi_rs_monitor_query_signature" not in st.session_state
        assert "aoi_rs_monitor_payload" not in st.session_state
        assert trackers["load_calls"] == []
        assert trackers["source_signature_calls"] == []
        assert trackers["db_calls"] == []
        assert clear_workbooks.call_count == int(admin)
    finally:
        st.query_params.clear()
        st.session_state.clear()


def test_oos_data_refresh_preserves_other_board_state(monkeypatch) -> None:
    from app.sections.alert_domain import refresh_controls
    from app.sections.alert_domain.capability import cpk_monitor_dashboard

    st.session_state.clear()
    st.query_params["admin"] = "true"
    trackers = _stub_page_dependencies(
        monkeypatch, clicked_keys={"oos_monitor_refresh_data"},
    )
    cleared = []
    monkeypatch.setattr(refresh_controls, "clear_oos_source_cache", lambda scopes: cleared.append(scopes))
    monkeypatch.setattr(cpk_monitor_dashboard, "render_cpk_monitor_section", lambda *args: None)
    st.session_state["alert_matrix_board_loaded"] = True
    st.session_state["cpk_monitor_query_signature"] = "cpk-selection"
    st.session_state["monitor_query_signature"] = "old-selection"
    try:
        _run_page()
        assert st.session_state["alert_matrix_board_loaded"] is True
        assert st.session_state["cpk_monitor_query_signature"] == "cpk-selection"
        assert bool(trackers["load_calls"]) is True
        assert len(cleared) == 1
    finally:
        st.query_params.clear()
        st.session_state.clear()


@pytest.mark.parametrize("selected_row", [
    "", "ijp_aa_oos", "ijp_hole_oos", "parts_oos", "iqc_evaporation_ng", "spc_oos",
    "spc_cpk_trend", "yield_trend_fluctuation", "qtime_sheet_oos",
])
def test_page_renders_filter_bar_once_and_passes_selection_when_matrix_loaded(
    monkeypatch, selected_row,
) -> None:
    """矩阵已加载：筛选条仍只由页面渲染一处，选择经 filter_selection 透传给矩阵。"""
    trackers = _stub_page_dependencies(monkeypatch)
    st.session_state.pop("monitor_query_signature", None)
    st.session_state["alert_matrix_board_loaded"] = True
    st.session_state['alert_matrix_selected_cell'] = f'{selected_row}|M678' if selected_row else ''

    _run_page()

    _assert_warning_header(trackers)
    _assert_module_structure(trackers)
    # 筛选条只渲染一处（无 widget key 重复）
    assert _matrix_filter_keys(trackers) == list(MATRIX_FILTER_KEYS)
    # 矩阵本体被调用，且拿到当前筛选选择（监控类型/产品/厂别三元组）
    assert len(trackers["matrix_board_calls"]) == 1
    assert trackers["db_calls"] == []  # Only a real red-cell chart can request a database input.
    selection = trackers["matrix_board_calls"][0]["filter_selection"]
    assert selection is not None
    monitor_type, selected_products, selected_factories = selection
    assert monitor_type == "ALL"
    assert list(selected_products) == list(SessionManager.AVAILABLE_PRODUCTS)
    assert list(selected_factories) == ["ARRAY", "OLED", "TP"]
    # 已加载分支渲染「收起」而非「加载」按钮（同在筛选行最右列）
    button_keys = [b["key"] for b in trackers["buttons"]]
    assert "btn_collapse_alert_matrix" in button_keys
    assert "btn_load_alert_matrix" not in button_keys
    _assert_row_layout(trackers, "btn_collapse_alert_matrix")
