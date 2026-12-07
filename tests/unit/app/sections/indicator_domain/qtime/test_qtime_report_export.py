"""Exercise the independent station and chamber export controls."""

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
from streamlit.testing.v1 import AppTest

from app.components import report_export as shared_export
from app.sections.indicator_domain.qtime import report_export
from src.indicator_domain.application.qtime.dtos import QTimeStepOption
from src.indicator_domain.application.qtime.errors import QTimeDataAccessError


def test_qtime_pdf_modes_export_independently_and_invalidate_old_downloads(monkeypatch):
    calls = []
    exports = []

    class ReportDate(date):
        @classmethod
        def today(cls):
            return date(2026, 12, 7)

    class Stations:
        decoration_path = Path("unused-test-ledger.xlsx")

        def get_filter_options(self, shop):
            if shop == "TP":
                raise QTimeDataAccessError("private fixture read failure")
            return {"step_options": (QTimeStepOption("Path A", "11000", "12000"),
                                     QTimeStepOption("Path B", "12000", "13000"))}

        def get_current_monitoring(self, **kwargs):
            calls.append(("station", kwargs))
            details = pd.DataFrame([
                {"prodcode": product, "step_desc": step, "lot_id": "LOT", "wait_time": wait, "q_spec": 12}
                for product, wait in [("M626", 3), ("M678", 5)]
                for step in ("Path A", "Path B")
            ])
            return SimpleNamespace(details=details, data_health={"status": "stale"})

    chamber_service = SimpleNamespace(enabled_products=("M626", "M678"), cache_signature=lambda: ("chamber-v1",))

    def load_chambers(service, **kwargs):
        calls.append(("chamber", kwargs))
        return {"details": pd.DataFrame([
            {"prod_code": product, "line": line, "chamber": "PT->OC1", "glass_id": product,
             "entry_time": pd.Timestamp("2026-12-07"), "duration_seconds": duration,
             "target_seconds": 600, "status": "正常"}
            for product in ("M626", "M678", "disabled")
            for line in ("3CEE001", "3CEE002")
            for duration in (120, 1001)
        ])}

    def generate(rows, **kwargs):
        exports.append((list(rows), kwargs))
        return b"%PDF-test"

    monkeypatch.setattr(report_export, "date", ReportDate)
    monkeypatch.setattr(report_export.ConfigLoader, "get_enabled_products", lambda: ["M626", "M678"])
    monkeypatch.setattr(report_export, "cached_chamber_report", load_chambers)
    monkeypatch.setattr(shared_export, "build_chart_report_pdf", generate)
    monkeypatch.setattr(report_export, "station_fixture", Stations(), raising=False)
    monkeypatch.setattr(report_export, "chamber_fixture", chamber_service, raising=False)

    app = AppTest.from_string("""
        from app.sections.indicator_domain.qtime.report_export import (
            chamber_fixture, render_qtime_report_export, station_fixture,
        )
        render_qtime_report_export(station_fixture, chamber_fixture)
    """).run()
    assert not app.exception and not app.expander and not calls
    app.query_params["admin"] = "true"
    app.run()
    app.multiselect(key="qtime_pdf_station_products").set_value(["M678"]).run()
    assert app.expander[0].label == "Q-Time 报告导出（PDF）" and not calls
    app.button(key="qtime_report_pdf_generate").click().run()
    assert calls == [("station", {"shop": "ARRAY", "step_descriptions": ("Path A", "Path B"),
                                 "products": (), "as_of": date(2026, 12, 7), "initialize_decisions": False})]
    station_rows, station_options = exports[0]
    assert [(row.product, row.title) for row in station_rows] == [("M678", "11000 → 12000｜Path A（旧快照）")]
    assert station_options["start_date"] == date(2026, 11, 1)
    assert list(station_rows[0].figures[0][1].data[0].y) == [5]
    assert len(app.get("download_button")) == 1

    app.radio(key="qtime_pdf_kind").set_value("蒸镀腔室").run()
    assert not app.get("download_button") and len(calls) == 1
    app.date_input(key="qtime_pdf_chamber_dates").set_value((date(2026, 12, 4), date(2026, 12, 7))).run()
    app.multiselect(key="qtime_pdf_chamber_lines").set_value(["3CEE002"]).run()
    app.button(key="qtime_report_pdf_generate").click().run()
    assert calls[-1] == ("chamber", {"as_of": date(2026, 12, 7), "start_date": date(2026, 12, 4),
                                     "end_date": date(2026, 12, 7)})
    chamber_rows, chamber_options = exports[1]
    assert chamber_options["start_date"] == date(2026, 12, 4)
    assert [row.title for row in chamber_rows] == ["3CEE002 | PT → OC1"]
    traces = chamber_rows[0].figures[0][1].data
    assert {trace.name: list(trace.y) for trace in traces} == {"M626": [120], "M678": [120]}
    assert len(app.get("download_button")) == 1
    app.date_input(key="qtime_pdf_chamber_dates").set_value((date(2026, 11, 1), date(2026, 12, 7))).run()
    assert not app.get("download_button") and not app.button and app.error
    app.date_input(key="qtime_pdf_chamber_dates").set_value((date(2026, 12, 7),)).run()
    assert not app.exception and not app.button and app.info

    app.radio(key="qtime_pdf_kind").set_value("重点站点").run()
    app.selectbox(key="qtime_pdf_station_shop").set_value("TP").run()
    assert not app.exception and not app.button and not app.get("download_button")
    assert [error.value for error in app.error] == ["导出站点暂不可用，请稍后重试。"]
