"""Exercise the actual SPC page without database, workbook or chart side effects."""
from datetime import datetime, timedelta
import json
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest


@pytest.fixture
def page(monkeypatch):
    from src.shared_kernel.infrastructure import indicator_cache
    from app.components import page_header
    from app.manager.session_manager import SessionManager
    from app.sections.inline_domain.spc import scroll_layout, spc_dashboard, spc_export
    from app.utils import reloader, step_labels
    from app.utils.app_setup import AppSetup
    from src.inline_domain import composition
    from src.inline_domain.application.monitor.monitor_service import MonitorAnalysisService
    from src.inline_domain.application.shared import decision_signature
    from src.inline_domain.application.spc.spc_service import SpcReportService
    from src.shared_kernel.config import ConfigLoader
    from src.shared_kernel.infrastructure import db_handler

    state = {
        "loads": 0, "products": [], "charts": 0, "alerts": 0, "alert_products": [],
        "refreshes": [], "revisions": [], "db_inits": 0,
    }
    indicators = pd.DataFrame([
        {"prod_code": "Z553", "factory": "ARRAY", "step_id": "1B990", "param_name": "TFT_7_SS_S_V2"},
        {"prod_code": "Z553", "factory": "ARRAY", "step_id": "1B990", "param_name": "TFT_7_VTH_L_V2"},
        {"prod_code": "Z553", "factory": "OLED", "step_id": "2120A", "param_name": "UNI"},
    ])
    report = SimpleNamespace(
        indicators_df=indicators, raw_measurements_df=indicators.copy(),
        sheet_features_df=indicators.copy(), period_capability_df=pd.DataFrame(),
    )

    def load(**kwargs):
        state["loads"] += 1
        product = json.loads(kwargs["query_config_json"])["prod_code"]
        state["products"].append(product)
        if state.get("mode") == "failure":
            raise RuntimeError("private producer diagnostic")
        if state.get("mode") == "empty":
            return SimpleNamespace(**{
                name: pd.DataFrame() for name in (
                    "indicators_df", "raw_measurements_df", "sheet_features_df", "period_capability_df",
                )
            })
        frames = {name: frame.assign(prod_code=product) if not frame.empty else frame
                  for name, frame in vars(report).items()}
        return SimpleNamespace(**frames)

    def charts(**kwargs):
        state["charts"] += 1

    def alerts(product, **kwargs):
        state["alerts"] += 1
        state["alert_products"].append(product)

    def db_manager():
        state["db_inits"] += 1
        return object()

    monkeypatch.setattr(AppSetup, "initialize_app", lambda: None)
    monkeypatch.setattr(SessionManager, "get_active_config", lambda: SimpleNamespace(
        data_source=SimpleNamespace(product_code="M626")))
    monkeypatch.setattr(SessionManager, "AVAILABLE_PRODUCTS", ["M626", "Z553", "Z622"])
    monkeypatch.setattr(ConfigLoader, "get_enabled_products", lambda: ["M626", "Z553", "Z622"])
    monkeypatch.setattr(db_handler, "DatabaseManager", db_manager)
    monkeypatch.setattr(step_labels, "get_cached_step_description_map", lambda _: {})
    monkeypatch.setattr(scroll_layout, "render_spc_page_scroll_layout", lambda: None)
    monkeypatch.setattr(page_header, "detect_project_changes", lambda: False)
    monkeypatch.setattr(page_header, "bump_indicator_product_revision",
                        lambda indicator, product: state["revisions"].append((indicator, product)))
    monkeypatch.setattr(reloader, "deep_reload_modules", lambda: None)
    monkeypatch.setattr(page_header, "extract_cached_funcs", lambda *args: [])
    monkeypatch.setattr(indicator_cache, "build_indicator_product_cache_signature", lambda *args: "test-revision")
    monkeypatch.setattr(composition, "refresh_raw_measurements",
                        lambda db, product, date, *, refresh_days: state["refreshes"].append(product) or True)
    monkeypatch.setattr(MonitorAnalysisService, "get_time_window", lambda: (
        pd.Timestamp("2026-08-01"), pd.Timestamp("2026-11-13")))
    monkeypatch.setattr(decision_signature, "get_scope_decision_signature", lambda *args: "test-decisions")
    monkeypatch.setattr(composition, "build_spc_repository", lambda *args: object())
    monkeypatch.setattr(spc_export, "get_scope_decision_signature", lambda *args: "test-decisions")
    monkeypatch.setattr(spc_export, "build_spc_repository", lambda *args: object())
    monkeypatch.setattr(composition, "build_spc_input_signature", lambda *args: "test-snapshot")
    monkeypatch.setattr(composition, "build_spc_sheet_membership_store", lambda: object())
    monkeypatch.setattr(composition, "build_spc_sheet_membership_policy_signature", lambda _: "test-policy")
    monkeypatch.setattr(composition, "build_spc_sheet_membership_coverage", lambda *args: None)
    monkeypatch.setattr(SpcReportService, "get_spc_report_data", staticmethod(load))
    monkeypatch.setattr(spc_dashboard, "render_spc_indicator_sections", charts)
    monkeypatch.setattr(spc_dashboard, "render_saved_spc_alerts", alerts)
    app = AppTest.from_file(str(Path(__file__).parents[4] / "app/pages/SPC监控报表.py"))
    return app, state


def submit_product(app, product):
    app.selectbox(key="header_prod_sel_SPC监控报表").select(product)
    return app.button(key="header_product_query_SPC监控报表_submit").click().run()


def test_spc_product_query_and_refresh_use_only_the_confirmed_product(page):
    app, state = page
    app.query_params["admin"] = "true"
    app.session_state["selected_product_code"] = "M626"
    app.run()
    assert not app.exception
    assert state["products"] == state["alert_products"] == []
    assert state["db_inits"] == 0
    assert app.button(key="btn_refresh_SPC监控报表").disabled
    assert app.button(key="btn_clear_SPC监控报表").disabled
    assert not any(section.label == "SPC 报告导出" for section in app.expander)

    submit_product(app, "Z622")
    assert not app.exception
    assert state["products"] == state["alert_products"] == ["Z622"]
    assert any(caption.value.startswith("当前报表产品：Z622") for caption in app.caption)
    assert not any(control.label == "导出产品" for control in app.multiselect)

    app.selectbox(key="header_prod_sel_SPC监控报表").select("M626").run()
    assert any(caption.value.startswith("当前报表产品：Z622") for caption in app.caption)
    app.button(key="btn_refresh_SPC监控报表").click().run()
    assert not app.exception
    assert state["refreshes"] == ["Z622"]
    assert set(state["products"]) == set(state["alert_products"]) == {"Z622"}
    assert state["revisions"] and {product for _, product in state["revisions"]} == {"Z622"}
    assert app.session_state["selected_product_code"] == "M626"

    submit_product(app, "M626")
    assert not app.exception
    assert state["products"][-1] == state["alert_products"][-1] == "M626"
    assert state["refreshes"] == ["Z622"]


def test_spc_product_switch_invalidates_chart_query_and_export(page, monkeypatch):
    from app.sections.inline_domain.spc import spc_export

    app, state = page
    app.query_params["admin"] = "true"
    app.run()
    submit_product(app, "Z622")
    app.multiselect(key="spc_step_filter").select("1B990").run()
    next(button for button in app.button if button.label == "查询" and not button.key).click().run()
    assert state["charts"] == 1

    exported = []

    def build_pdf(products, *, load_report, **kwargs):
        for product in products:
            load_report(product)
            exported.append(product)
        return b"fixture PDF"

    monkeypatch.setattr(spc_export, "build_spc_pdf", build_pdf)
    app.button(key="spc_pdf_generate").click().run()
    assert not app.exception
    assert exported == ["Z622"]
    assert app.session_state[spc_export.EXPORT_STATUS_KEY].get_export().data == b"fixture PDF"

    charts_before_switch = state["charts"]
    submit_product(app, "M626")
    assert not app.exception
    assert state["charts"] == charts_before_switch
    assert app.session_state[spc_export.EXPORT_STATUS_KEY].get_export() is None
    app.button(key="spc_pdf_generate").click().run()
    assert exported == ["Z622", "M626"]
    submit_product(app, "Z622")
    assert not app.exception
    assert state["charts"] == charts_before_switch


def test_spc_cascade_filters_use_one_fragment_and_require_query(page):
    app, state = page
    app.run()
    submit_product(app, "Z553")
    assert not app.exception
    assert state["loads"] == 1
    # AppTest itself always requests a full script run. Widget metadata proves
    # browser events route to the fragment; browser verification checks counts.
    metadata = app.session_state._state._new_widget_state.widget_metadata
    filter_ids = [widget.id for widget in [
        app.selectbox(key="spc_factory_filter"),
        app.multiselect(key="spc_step_filter"),
        app.multiselect(key="spc_param_filter"),
        next(button for button in app.button if button.label == "查询" and not button.key),
    ]]
    fragment_ids = {metadata[widget_id].fragment_id for widget_id in filter_ids}
    assert None not in fragment_ids, "Filter events currently rerun the full page and report loader"
    assert len(fragment_ids) == 1
    app.multiselect(key="spc_step_filter").select("1B990").run()
    assert not app.exception
    app.multiselect(key="spc_param_filter").unselect("TFT_7_VTH_L_V2").run()
    assert state["charts"] == 0
    next(button for button in app.button if button.label == "查询" and not button.key).click().run()
    assert not app.exception
    assert state["charts"] == 1
    app.selectbox(key="spc_factory_filter").select("OLED").run()
    assert not app.exception
    assert app.multiselect(key="spc_step_filter").value == []
    assert state["charts"] == 1


@pytest.mark.parametrize("mode", ["empty", "failure"])
def test_spc_unavailable_report_still_displays_saved_alerts(page, mode):
    app, state = page
    state["mode"] = mode
    app.run()
    submit_product(app, "Z553")
    assert not app.exception
    assert state["alerts"] == 1
    assert state["charts"] == 0
    assert not app.multiselect
    assert all("private producer diagnostic" not in error.value for error in app.error)
    assert not app.tabs and not app.get("download_button")


def test_spc_console_before_query_and_after_switch(page, monkeypatch, tmp_path):
    from src.shared_kernel.config import ConfigLoader

    app, state = page
    app.query_params["admin"] = "ture"
    resolved = []

    def ledger(domain, key):
        resolved.append((domain, key))
        return tmp_path / "custom.xlsx"

    monkeypatch.setattr(ConfigLoader, "get_domain_resource_path", ledger)
    app.run(timeout=15)
    assert not app.exception
    assert [tab.label for tab in app.tabs] == ["SPC 报告导出", "预警中心 · 台账维护", "点位明细导出"]
    assert [exp.label for exp in app.expander].count("控制台") == 1
    assert not resolved
    assert app.selectbox(key="spc_ledger_type").options == ["OOS", "OOC", "CPK/CPM"]
    app.selectbox(key="spc_ledger_type").select("CPK/CPM").run()
    assert resolved[-1] == ("inline_domain", "spc_cpk_cpm_decoration")
    assert not app.get("download_button")
    (tmp_path / "custom.xlsx").write_bytes(b"entire workbook")
    for kind in ["OOS", "OOC", "CPK/CPM"]:
        app.selectbox(key="spc_ledger_type").select(kind).run()
        assert len(app.get("download_button")) == 1
    assert state["db_inits"] == state["loads"] == 0
    submit_product(app, "Z622")
    assert not app.exception
    assert app.selectbox(key="spc_ledger_type").value == "CPK/CPM"
    assert len(app.tabs) == 3 and len(app.get("download_button")) == 1
    assert app.button(key="spc_pdf_generate")


def test_point_export_scope_and_download_invalidation(page, monkeypatch):
    from app.sections.inline_domain.spc import spc_console

    app, state = page
    calls = []
    monkeypatch.setattr(spc_console, "build_point_archive", lambda *args: calls.append(args) or b"zip")
    app.query_params["admin"] = "true"
    app.run()
    app.multiselect(key="spc_points_products").select("Z553").run()
    end = datetime(2026, 1, 5, 12)
    start = end - timedelta(days=6)
    app.datetime_input(key="spc_points_start").set_value(start)
    app.datetime_input(key="spc_points_end").set_value(end).run()
    assert not calls
    app.button(key="spc_points_generate").click().run()
    assert not app.exception
    assert calls == [(("Z553",), start, end)]
    assert len(app.get("download_button")) == 1
    app.datetime_input(key="spc_points_start").set_value(end + timedelta(minutes=1)).run()
    assert not app.get("download_button") and app.error
    assert state["db_inits"] == 0
    app.datetime_input(key="spc_points_start").set_value(start)
    app.multiselect(key="spc_points_products").set_value([]).run()
    app.button(key="spc_points_generate").click().run()
    assert calls[-1] == (("M626", "Z553", "Z622"), start, end)
    app.query_params.clear()
    app.run()
    assert not app.tabs and not app.get("download_button")
    assert "spc_points_generation_status" not in app.session_state
