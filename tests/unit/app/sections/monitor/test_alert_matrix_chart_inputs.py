"""Optional charts reuse exactly one authorized saved selection per red cell."""
from datetime import date
from importlib import import_module
from inspect import signature
from types import SimpleNamespace

import pandas as pd
import pytest

from app.sections.alert_domain.matrix import detail_inputs
from src.inline_domain import composition
from src.inline_domain.application.shared import decision_signature


DAY = date(2026, 12, 15)


@pytest.mark.parametrize("scope,service_name,expected_frame", [
    ("ctq", "CtqReportService", "sheet_features_df"),
    ("aoi_tt", "AoiTtReportService", "tt_details_df"),
    ("aoi_rs", "AoiRsReportService", "rs_details_df"),
])
def test_selected_chart_uses_source_arguments_and_preserves_saved_rows(
    monkeypatch, scope, service_name, expected_frame,
):
    saved = pd.DataFrame({"Sheet ID": ["S1"]})
    reads = []
    calls = []

    def read(row_key, product, day):
        reads.append((row_key, product, day))
        return {"state": "alert", "alerts": saved}

    module = import_module(f"src.inline_domain.application.{scope}.{scope}_service")
    service = getattr(module, service_name)
    method = f"get_{scope}_report_data"
    contract = signature(getattr(service, method))
    view = SimpleNamespace(**{key: pd.DataFrame({"key": [key]}) for key in detail_inputs._OOS_FRAMES})

    def report(**kwargs):
        contract.bind(**kwargs)
        calls.append(kwargs)
        return view

    def filter_charts(frame, alerts, key_map):
        assert alerts.equals(saved)
        return frame

    db = object()
    monkeypatch.setattr(detail_inputs.alert_results, "read_alert_result", read)
    monkeypatch.setattr(detail_inputs, "_report_end_date", lambda: DAY)
    monkeypatch.setattr(detail_inputs, "filter_report_by_alert_keys", filter_charts)
    monkeypatch.setattr(detail_inputs, "build_indicator_product_cache_signature", lambda *_: "chart")
    monkeypatch.setattr(detail_inputs, "get_indicator_product_revision", lambda row, product: f"{row}:{product}")
    monkeypatch.setattr(decision_signature, "get_scope_decision_signature", lambda *_: "fixture")
    monkeypatch.setattr(composition, f"build_{scope}_repository", lambda manager, product: (manager, product))
    monkeypatch.setattr(service, method, staticmethod(report))
    key = f"{scope}_oos"
    bundle = detail_inputs.build_default_detail_loaders(db)[key]("M678", DAY)
    assert not bundle.get("chart_unavailable")
    assert reads == [(key, "M678", DAY)]
    assert len(calls) == 1 and calls[0]["_data_port"] == (db, "M678")
    assert calls[0]["product_revision"] == f"{key}:M678"
    assert bundle["frames"][expected_frame].equals(getattr(view, expected_frame))
    assert bundle["alerts_df"].equals(saved)


def test_database_failure_preserves_previously_published_selection(monkeypatch, caplog):
    saved = pd.DataFrame({"Sheet ID": ["S1"]})
    monkeypatch.setattr(detail_inputs.alert_results, "read_alert_result",
                        lambda *_: {"state": "alert", "alerts": saved})

    def offline(_):
        raise OSError("private-connection-details")

    monkeypatch.setattr(detail_inputs, "_resolve_db_manager", offline)
    result = detail_inputs.load_detail("spc_oos", "M678", DAY)
    assert result["chart_unavailable"] and result["alerts_df"].equals(saved)
    assert "private-connection-details" not in caplog.text
