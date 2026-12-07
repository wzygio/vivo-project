from datetime import datetime
from io import BytesIO

from openpyxl import load_workbook
import streamlit as st
from streamlit.testing.v1 import AppTest

from app.components import report_export


def test_aoi_tt_export_loads_only_its_own_scope_without_submitting_query(monkeypatch):
    from app.sections.inline_domain.aoi_tt import aoi_tt_export as tt

    captured = []
    enabled = ["M626", "M678"]
    monkeypatch.setattr(tt.ConfigLoader, "get_enabled_products", lambda: enabled)
    monkeypatch.setattr(tt, "get_indicator_product_revision", lambda *_: st.session_state["revised"])
    monkeypatch.setattr(tt, "build_chart_report_pdf", lambda rows, **kwargs: captured.extend(rows) or b"%PDF-test")
    app = AppTest.from_string("""
        from datetime import date
        from types import SimpleNamespace
        import pandas as pd
        import streamlit as st
        from app.sections.inline_domain.aoi_tt.aoi_tt_export import render_aoi_tt_pdf_export

        st.checkbox("更新测量值", key="revised")
        def load_report(product):
            st.session_state["loaded"] = [*st.session_state.get("loaded", []), product]
            details = pd.DataFrame([
                {"prod_code": product, "factory": factory, "step_id": step, "tt_name": "TDSUM",
                 "start_time": pd.Timestamp("2026-11-25"), "sheet_id": "S1", "lot_id": "L1",
                 "tt_qty": count, "particle_size": particle}
                for factory, step in [("ARRAY", "11620"), ("OLED", "21320")]
                for particle, count in [("S", 2), ("Total", 6)]
            ])
            return SimpleNamespace(
                tt_details_df=details, spec_df=pd.DataFrame(),
                indicators_df=details[["prod_code", "factory", "step_id", "tt_name"]].drop_duplicates(),
            )
        render_aoi_tt_pdf_export(
            start_date=date(2026, 11, 1), end_date=date(2026, 12, 4), load_report=load_report,
            load_step_desc_map=lambda: {"11620": "PSI_FI_AOI"},
        )
    """).run()
    assert not app.exception and all(button.key != "aoi_tt_report_pdf_generate" for button in app.button)
    app.query_params["admin"] = "true"
    app.run()
    assert app.multiselect(key=tt.PRODUCT_SELECTION_KEY).value == ["M626", "M678"]
    assert app.multiselect(key=tt.FACTORY_SELECTION_KEY).value == ["ARRAY"]
    assert "loaded" not in app.session_state
    app.multiselect(key=tt.PRODUCT_SELECTION_KEY).set_value(["M678"]).run()
    app.multiselect(key=tt.FACTORY_SELECTION_KEY).set_value(["ARRAY", "OLED"]).run()
    app.multiselect(key=tt.PARTICLE_SELECTION_KEY).set_value(["S"]).run()
    assert not app.exception and not captured and "loaded" not in app.session_state
    app.button(key="aoi_tt_report_pdf_generate").click().run()
    assert not app.exception and app.session_state["loaded"] == ["M678"]
    assert [(row.product, row.factory, row.title) for row in captured] == [
        ("M678", "ARRAY", "TDSUM | 站点 11620 PSI_FI_AOI | Particle Size: S"),
        ("M678", "OLED", "TDSUM | 站点 21320 | Particle Size: Total"),
    ]
    assert all(len(row.figures) == 3 for row in captured)
    assert len(app.get("download_button")) == 1
    app.checkbox(key="revised").check().run()
    assert not app.get("download_button")
    app.button(key="aoi_tt_report_pdf_generate").click().run()
    assert len(app.get("download_button")) == 1
    app.multiselect(key=tt.PRODUCT_SELECTION_KEY).set_value(["M626"]).run()
    assert not app.get("download_button")
    app.button(key="aoi_tt_report_pdf_generate").click().run()
    assert len(app.get("download_button")) == 1 and captured[-1].product == "M626"
    enabled.clear()
    app.run()
    assert not app.exception and all(button.key != "aoi_tt_report_pdf_generate" for button in app.button)
    assert not app.get("download_button")


def test_yield_export_uses_submitted_codes_and_selected_lot(monkeypatch):
    from app.sections.yield_domain import code_analysis, yield_dashboard

    monkeypatch.setattr(yield_dashboard, "_build_compact_render_payload", lambda *args, **kwargs: {})
    monkeypatch.setattr(yield_dashboard, "render_compact_payload_contents", lambda payload: None)
    monkeypatch.setattr(code_analysis, "create_group_batch_selection_ui", lambda **kwargs: {
        "groups": ["G"], "codes_by_group": {"G": ["C1", "C2"]}, "should_render": st.session_state["queried"],
    })
    def forbid_pdf(*args, **kwargs):
        raise AssertionError("Yield payload export must not render a PDF")

    monkeypatch.setattr(code_analysis.ConfigLoader, "get_enabled_products", lambda: ["M626"])
    monkeypatch.setattr(report_export, "build_chart_report_pdf", forbid_pdf)
    monkeypatch.setattr(yield_dashboard, "_build_code_expander_label", lambda _, code, __: code)

    app = AppTest.from_string("""
        from datetime import date
        import pandas as pd
        import streamlit as st
        from app.sections.yield_domain.code_analysis import render_code_analysis_section
        from app.sections.yield_domain.yield_dashboard import _state_key_fragment

        st.checkbox("查询", key="queried")
        altered_layout = st.checkbox("切换布局", key="layout")
        fragment = _state_key_fragment("yield_manual:M626", "G", "C2")
        st.session_state[f"compact_sheet_lot_{fragment}"] = st.selectbox("Lot", ["L1", "L2"])
        trend = {
            period: pd.DataFrame([
                {"defect_group": group, "defect_desc": code, "time_period": label,
                 "defect_rate": count / 1000, "total_panels": 1000, "defect_panel_count": count}
                for group, code, count in [("G", "C1", 1), ("G", "C2", 3), ("G", "C3", 5), ("OTHER", "C2", 7)]
            ])
            for period, label in [("monthly", "2026-11"), ("weekly", "2026-W48"), ("daily", "2026-11-25")]
        }
        lot_data = {"code_level_details": {
            group: pd.DataFrame([
                {"defect_desc": code, "lot_id": lot, "warehousing_time": "20261125",
                 "defect_rate": .003, "total_panels": 1000, "defect_panel_count": 3}
                for code, lot in entries
            ])
            for group, entries in {
                "G": [("C1", "L1"), ("C2", "L1"), ("C2", "L2"), ("C3", "L3")],
                "OTHER": [("C2", "L4")],
            }.items()
        }}
        def load():
            st.session_state["loads"] = st.session_state.get("loads", 0) + 1
            sheets = [("=SHEET_1", "L1", 3), ("SHEET_2", "L2", 1), ("SHEET_3", "L1", 0)]
            return {
                "sheet_data": {
                    "group_level_summary_for_table": pd.DataFrame([
                        {"sheet_id": sheet, "lot_id": lot, "warehousing_time": "20261125", "total_panels": 100}
                        for sheet, lot, count in sheets
                    ]),
                    "code_level_details": {"G": pd.DataFrame([
                        {"sheet_id": sheet, "lot_id": lot, "defect_desc": "C2",
                         "defect_rate": count / 100, "defect_panel_count": count}
                        for sheet, lot, count in sheets if count
                    ])},
                },
                "mapping_data": pd.DataFrame([
                    {"defect_group": "G", "defect_desc": code, "batch_no": "26/11/25",
                     "batch_total_input": 300, "panel_id": f"L0000000101{coord}"}
                    for code, coord in [("C1", "1AA0"), ("C2", "1BB0"), ("C3", "1AA0")]
                ]),
                "errors": [],
            }
        render_code_analysis_section(
            pd.DataFrame(), warning_lines={}, mwd_code_data=trend, lot_data=lot_data, sheet_data=None,
            mapping_data=None, hotspot_scripts=[], product_code="M626", detail_loader=load,
            data_signature="generation-1", report_period=(date(2026, 11, 1), date(2026, 12, 4)),
            mapping_layout={"row_labels": ["1A"] if altered_layout else ["1A", "1B"],
                            "column_labels": ["A0", "B0"]},
        )
    """)
    app.query_params["admin"] = "true"
    app.run()
    assert not app.exception and not app.button
    app.checkbox(key="queried").check().run()
    assert not app.exception and not app.get("download_button")
    previous_loads = app.session_state["loads"]
    app.button(key="yield_report_payload_generate").click().run()
    assert not app.exception
    assert app.session_state["loads"] == previous_loads + 1
    generated = app.session_state["yield_report_payload_generation_status"].get_export()
    assert generated.filename == "Yield_M626_2026-11-01_2026-12-04.xlsx"
    workbook = load_workbook(BytesIO(generated.data))
    assert workbook.sheetnames == ["月周天", "Mapping", "Lot", "Sheet"]
    trend_rows = list(workbook["月周天"].values)[1:]
    assert trend_rows[:3] == [
        ("M626", "G", "C1", "月", "2026-11", 1000, 1, .001),
        ("M626", "G", "C1", "周", "2026-W48", 1000, 1, .001),
        ("M626", "G", "C1", "天", "2026-11-25", 1000, 1, .001),
    ]
    assert [row[2] for row in trend_rows] == ["C1"] * 3 + ["C2"] * 3
    assert workbook["月周天"]["H2"].number_format == "0.0000%"
    mapping_rows = list(workbook["Mapping"].values)[1:]
    assert [(row[2], *row[4:]) for row in mapping_rows if row[-1]] == [
        ("C1", "1A", "A0", 300, 1), ("C2", "1B", "B0", 300, 1),
    ]
    assert len(mapping_rows) == 8
    lot_rows = list(workbook["Lot"].values)[1:]
    assert [(row[2], row[3]) for row in lot_rows] == [("C1", "L1"), ("C2", "L1"), ("C2", "L2")]
    assert lot_rows[0][4] == datetime(2026, 11, 25)
    sheet = workbook["Sheet"]
    sheet_rows = list(sheet.values)[1:]
    assert [(row[2:5], row[-3:]) for row in sheet_rows] == [
        (("C2", "L1", "=SHEET_1"), (100, 3, .03)), (("C2", "L1", "SHEET_3"), (100, 0, 0)),
    ]
    assert sheet["E2"].data_type == "s"
    assert sheet.freeze_panes == "A2" and sheet.auto_filter.ref == "A1:J3"
    assert app.get("download_button")[0].proto.label == "下载图表数据（XLSX）"
    app.selectbox[0].set_value("L2").run()
    assert not app.get("download_button")
    app.button(key="yield_report_payload_generate").click().run()
    assert len(app.get("download_button")) == 1
    generated = app.session_state["yield_report_payload_generation_status"].get_export()
    workbook = load_workbook(BytesIO(generated.data))
    assert [row[2:5] for row in list(workbook["Sheet"].values)[1:]] == [("C2", "L2", "SHEET_2")]
    app.checkbox(key="layout").check().run()
    assert not app.get("download_button")
