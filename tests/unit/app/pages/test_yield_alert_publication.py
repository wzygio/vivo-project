"""Real page publishes its alerts before unrelated Sheet/Mapping failures."""
from datetime import datetime, timedelta
import importlib
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from app.components import page_header
from src.shared_kernel.config import ConfigLoader
from app.sections.yield_domain import resource_config, weekly_export
from app.utils.app_setup import AppSetup
from src.shared_kernel.infrastructure import db_handler
from src.yield_domain import composition
from src.yield_domain.application.alert_results import YieldAlertResults
from src.yield_domain.infrastructure.alert_result_workbooks import YieldAlertWorkbookStore


def test_page_publishes_results_and_defers_sheet_failure_until_details_requested(monkeypatch, tmp_path):
    analysis_module = importlib.import_module("src.yield_domain.application.yield_service")
    analysis = analysis_module.YieldAnalysisService
    today = datetime.now().astimezone()
    day = today.date()
    health = {"status": "fresh", "refreshed_at": today.isoformat()}
    publisher = YieldAlertResults(YieldAlertWorkbookStore({"lot": tmp_path / "lots.xlsx",
        "trend": tmp_path / "trends.xlsx"}), policy_signature=lambda product: "fixture",
        ttl_seconds=43200)
    config = SimpleNamespace(data_source=SimpleNamespace(product_code="M678"), processing={})
    monkeypatch.setattr(AppSetup, "initialize_app", lambda: None)
    monkeypatch.setattr(ConfigLoader, "load_config", lambda product: config if product == config.data_source.product_code else None)
    monkeypatch.setattr(ConfigLoader, "get_domain_resource_dir", lambda domain: tmp_path)
    monkeypatch.setattr(page_header, "render_page_header", lambda **kwargs: config.data_source.product_code)
    monkeypatch.setattr(db_handler, "DatabaseManager", lambda: None)
    monkeypatch.setattr(composition, "build_yield_alert_results", lambda: publisher)
    monkeypatch.setattr(resource_config, "get_dashboard_resource_config", lambda config, revision: config)
    monkeypatch.setattr(resource_config, "get_code_monthly_rate_threshold", lambda: 1.0)
    context = {"analysis_start_date": str(day - timedelta(days=30)), "analysis_end_date": str(day),
               "modifier_signature": "m", "warning_signature": "w", "rate_override_signature": "r"}
    monkeypatch.setattr(analysis, "build_cache_context", lambda *args, **kwargs: context)
    monkeypatch.setattr(analysis, "get_data_health", lambda *args, **kwargs: health)
    for name in ("get_mwd_trend_data", "get_code_level_trend_data"):
        monkeypatch.setattr(analysis, name, lambda *args, **kwargs: {"weekly": pd.DataFrame()})
    monkeypatch.setattr(analysis, "get_lot_defect_rates", lambda *args, **kwargs: None)
    monkeypatch.setattr(analysis, "get_modified_panel_details", lambda *args, **kwargs: pd.DataFrame())
    monkeypatch.setattr(
        analysis, "load_static_warning_lines",
        lambda *args, **kwargs: pytest.fail("Empty Panel input must not read the warning workbook"),
    )
    sheet_calls = []
    def sheet_failure(*args, **kwargs):
        sheet_calls.append(True)
        raise analysis_module.YieldDataLoadError("internal source failure")
    monkeypatch.setattr(analysis, "get_sheet_defect_rates", sheet_failure)
    monkeypatch.setattr(analysis, "get_mapping_data", lambda *args, **kwargs: pd.DataFrame())
    page = Path(__file__).resolve().parents[4] / "app/pages/入库不良率分析看板.py"
    # A download created before the first query must reflect the new publications.
    monkeypatch.setattr(ConfigLoader, "get_enabled_products", lambda **_: ["M678"])
    monkeypatch.setattr(weekly_export, "_input_revision", lambda _: ((tmp_path / "lots.xlsx").exists(),))
    app = AppTest.from_file(str(page))
    app.session_state["yield_weekly_report"] = weekly_export.WeeklyYieldExport(
        weekly_export.ReportWeek.previous(), ("M678",), b"old", (False,),
    )
    app.run(timeout=20)
    assert not app.exception
    assert (tmp_path / "lots.xlsx").exists()
    assert (tmp_path / "trends.xlsx").exists()
    assert not app.get("download_button")
    assert any("周报数据已更新" in item.value for item in app.info)
    assert publisher.read("M678", "lot", day).status == "no_data"
    assert publisher.read("M678", "trend", day).status == "no_data"
    assert not app.error
    assert not sheet_calls
    assert any('Group Level' in item.value for item in app.subheader)
    assert [item.label for item in app.expander[:3]] == [
        '良率周报导出（PPT）', 'Lot 超规预警中心（周度，ISO周）', '趋势预警中心（周度，ISO周）',
    ]
    assert all("internal source failure" not in item.value for item in app.error)
    versions = {path.name: path.stat().st_mtime_ns for path in tmp_path.glob("*.xlsx")}
    app.run()
    assert not app.exception
    assert {path.name: path.stat().st_mtime_ns for path in tmp_path.glob("*.xlsx")} == versions
    # Requesting details crosses the lazy boundary and reports the failed Sheet
    # source locally, without relabelling it as a page/publication failure.
    from app.sections.yield_domain.lazy_details import load_report_details
    detail = load_report_details(
        config, tmp_path, source_signature="fixture", cache_context=context,
    )
    assert sheet_calls == [True]
    assert detail["sheet_data"] is None
    assert detail["errors"] == ["Sheet 分布暂时无法加载，请稍后重试。"]
