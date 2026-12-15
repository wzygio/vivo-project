"""Normal, empty, failed and invalidated concentration sessions."""
import pytest
from streamlit.testing.v1 import AppTest

from app.sections.quality_trace_domain.concentration import dashboard as ui

APP = """
from app.sections.quality_trace_domain.concentration.dashboard import render_report
render_report()
"""


def sample(payload, products):
    scope = dict(module=payload["module"], factory=payload["factory"], product=products[0])
    group = dict(count=2, share=1., cpk=None, cpm=None, label="2026-12-01",
                 value=90., decision="insufficient", baseline=None)
    return dict(complete=False, input_count=1, coverage=[dict(scope, status="partial", start=None,
                end=None, matched_sheets=1, chamber_count=0)], series=[dict(scope, step_id="S1",
                parameter="S2", unit="Lot", dimension="day", period="", groups=[group])])


def test_input_changes_clear_plot_and_failure_replaces_results(monkeypatch):
    calls = []
    def query(payload, products):
        calls.append(payload)
        if len(calls) > 1:
            raise ui.client.QueryError("来源不可用")
        return sample(payload, products)
    monkeypatch.setattr(ui.client, "concentration", query)
    monkeypatch.setattr(ui.client, "access_revision", lambda: b"current")
    monkeypatch.setattr(ui.ConfigLoader, "get_enabled_products", lambda **_: ["Z517"])
    page = AppTest.from_string(APP).run()
    page.selectbox(key="concentration_module").select("Q-Time").run()
    page.text_area[0].set_value("123").run()
    assert page.button[0].disabled
    page.text_area[0].set_value("00000000001，00000000001").run()
    assert not calls
    page.button[0].click().run()
    assert not page.exception and len(calls) == 1
    assert calls[0]["sheet_ids"] == ["00000000001"]
    assert page.get("download_button") and page.get("plotly_chart")
    assert "批次线索" in page.info[0].value and page.warning
    page.selectbox(key="concentration_factory").select("OLED").run()
    assert not page.get("download_button") and not page.get("plotly_chart") and len(calls)==1
    page.button[0].click().run()
    assert page.error[0].value == "来源不可用" and not page.get("download_button")


def test_bad_configuration_and_bad_result_do_not_expose_details(monkeypatch):
    monkeypatch.setattr(ui.ConfigLoader, "get_enabled_products", lambda **_: [])
    page = AppTest.from_string(APP).run()
    assert page.error and not page.exception
    monkeypatch.setattr(ui.ConfigLoader, "get_enabled_products", lambda **_: ["Z517"])
    monkeypatch.setattr(ui.client, "access_revision", lambda: b"test")
    monkeypatch.setattr(ui.client, "concentration", lambda *_: {"debug":"MUST_NOT_LEAK"})
    page.run()
    page.text_area[0].set_value("00000000001").run()
    page.button[0].click().run()
    assert page.error and "MUST_NOT_LEAK" not in page.error[0].value
    assert not page.exception and not page.get("download_button")


def test_transport_rejects_other_scope_and_drops_private_fields(monkeypatch):
    body = dict(product="Z517", module="Q-Time", factory="ARRAY", sheet_ids=["00000000001"])
    result = sample(body, ["Z517"])
    result["series"][0]["groups"][0]["flag"] = "MUST_NOT_LEAK"
    monkeypatch.setattr(ui.client, "_read", lambda *_: result)
    assert "flag" not in str(ui.client.concentration(body, ["Z517"]))
    result["series"][0]["factory"] = "OLED"
    with pytest.raises(ui.client.QueryError):
        ui.client.concentration(body, ["Z517"])
