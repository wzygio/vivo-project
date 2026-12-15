"""Refresh a real AOI page after an operator releases an OOS Sheet in Excel."""
import json
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from src.shared_kernel.infrastructure import indicator_cache
from app.sections.shared import alert_results
from src.inline_domain.application.monitor.monitor_service import MonitorAnalysisService
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets

PRODUCT = "Z517"
SHEET = "L3Z66B01221"
LOT = "L3Z66B012AA"


def _source(scope, step):
    base = dict(prod_code=PRODUCT, step_id=step, factory="ARRAY")
    members = pd.DataFrame([
        dict(**base, start_time=pd.Timestamp("2026-12-13 11:17:04"), lot_id=LOT,
             sheet_id=f"L3Z66B012{i:02d}") for i in range(1, 31)
    ])
    if scope == "aoi_tt":
        details = members.assign(tt_name="TDSUM", tt_qty=100)
        details.loc[details.sheet_id.eq(SHEET), "tt_qty"] = 5000
        specs = pd.DataFrame([dict(**base, tt_name="TDSUM", usl=1100, ucl=900)])
        return SimpleNamespace(get_tt_details=lambda q: details, get_tt_spec_limits=lambda p: specs)
    details = members.iloc[[0, 20]].assign(rs_code="A5DMR", code_qty=[14, 240])
    specs = pd.DataFrame([
        dict(**base, rs_code="A5DMR", type_flag=k, spec=v, code_desc="A5DMR")
        for k, v in [("SHEET_ID", 20), ("LOT_RATIO", 7), ("MWD_RATIO", 0.5)]
    ])
    return SimpleNamespace(get_rs_details=lambda q: details, get_pass_through=lambda q: members,
                           get_rs_spec_limits=lambda p: specs)


def _isolate_page(monkeypatch, tmp_path, scope, port):
    def resource(domain, key, *args):
        return tmp_path / f"{key}.xlsx"

    def skip(*args, **kwargs):
        return None

    read = alert_results.read_alert_result

    def read_alert(key, *args, **kwargs):
        if key == f"{scope}_oos":
            return read(key, *args, **kwargs)
        return {"state": "ok", "alerts": pd.DataFrame(), "records": pd.DataFrame()}

    monkeypatch.setattr(alert_results, "read_alert_result", read_alert)
    monkeypatch.setattr(ConfigLoader, "get_domain_resource_path", staticmethod(resource))
    monkeypatch.setattr(MonitorAnalysisService, "get_time_window", staticmethod(
        lambda: (pd.Timestamp("2026-11-01"), pd.Timestamp("2026-12-15"))))
    revision_path = indicator_cache._revision_path
    monkeypatch.setattr(indicator_cache, "_revision_path", lambda k, p, d: revision_path(k, p, tmp_path))
    indicator_cache.bump_indicator_product_revision(f"{scope}_oos", PRODUCT, revision_dir=tmp_path)
    monkeypatch.setattr("src.shared_kernel.infrastructure.db_handler.DatabaseManager", object)
    monkeypatch.setattr("app.utils.step_labels.get_cached_step_description_map", lambda db: {})
    monkeypatch.setattr(f"src.inline_domain.composition.build_{scope}_repository", lambda *args: port)
    prefix = f"app.sections.inline_domain.{scope}"
    monkeypatch.setattr(f"{prefix}.{scope}_dashboard.publish_{scope}_report_alerts", lambda *args: True)
    export = "export_interaction" if scope == "aoi_rs" else "pdf_export"
    for target in (
        "app.utils.app_setup.AppSetup.initialize_app", "app.utils.reloader.deep_reload_modules",
        "app.components.page_header.detect_project_changes",
        f"{prefix}.{scope}_export.render_{scope}_{export}",
        f"{prefix}.{scope}_weekly_export.render_{scope}_weekly_export_interaction",
        f"{prefix}.trend_alerts.render_{scope}_trend_alerts",
    ):
        monkeypatch.setattr(target, skip)


@pytest.mark.parametrize("scope,step,quantity,expected", [
    ("aoi_rs", "15629", "value", 240),
    ("aoi_tt", "15620", "tt_qty", 5000),
])
def test_refresh_preserves_released_sheet_on_both_charts(
    tmp_path, monkeypatch, scope, step, quantity, expected,
):
    _isolate_page(monkeypatch, tmp_path, scope, _source(scope, step))
    path = tmp_path / f"{scope}_oos_decoration.xlsx"
    page = Path("app/pages") / f"{scope.upper()}监控报表.py"
    app = AppTest.from_file(str(page), default_timeout=25)
    app.query_params["admin"] = "true"
    app.run()
    app.selectbox[0].select(PRODUCT)
    next(b for b in app.button if b.key and b.key.endswith("_submit")).click().run()
    assert not app.exception
    assert not app.error
    detail = read_workbook_sheets(path, preserve_text=True)[PRODUCT]
    assert detail.flag.all()
    assert detail.loc[detail.point_id.eq(SHEET), quantity].item() == expected
    # RS has an independent Lot decision. Release it together with the Sheet.
    assert replace_workbook_sheets(path, {PRODUCT: detail.assign(flag=False)}).written
    next(b for b in app.button if b.key and b.key.startswith("btn_clear_")).click().run()
    assert not app.exception
    assert len(app.error) == 1 and "超规预警" in app.error[0].value
    app.multiselect(key=f"{scope}_step_filter").select(step).run()
    next(b for b in app.button if b.label == "查询" and not b.key).click().run()
    assert not app.exception
    assert any("点位ID" in table.value and SHEET in table.value["点位ID"].values
               for table in app.dataframe)
    shown = {}
    for chart in app.get("plotly_chart"):
        if not chart.proto.id.endswith("_sheet"):
            continue
        trace = json.loads(chart.proto.spec)["data"][0]
        index = next(i for i, x in enumerate(trace["x"]) if SHEET in x)
        shown["main" if "_report_" in chart.proto.id else "alert"] = trace["y"][index]
    saved = read_workbook_sheets(path, preserve_text=True)[PRODUCT]
    row = saved.loc[saved.point_id.eq(SHEET)].iloc[0]
    assert not row.flag and row[quantity] == expected
    assert shown == {"alert": expected, "main": expected}
