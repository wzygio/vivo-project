from datetime import date

import plotly.graph_objects as go
import pymupdf
import pytest
from streamlit.testing.v1 import AppTest

from app.charts import report_pdf


def test_shared_pdf_preserves_chart_rows_and_releases_temporary_images(tmp_path, monkeypatch):
    def write_images(*, fig, file, **kwargs):
        assert len(fig) == len(file) == 4
        for index, path in enumerate(file, start=1):
            pixmap = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 10 + index, 10), False)
            pixmap.clear_with(205)
            pixmap.save(path)

    monkeypatch.setattr(report_pdf.pio, "write_images", write_images)
    source = go.Figure(go.Bar(y=[1]), layout={"title": "原图"})
    rows = [
        report_pdf.ReportChartRow("M626", "OLED", "21320 · DSUM_L", (("趋势", source),) * 3),
        report_pdf.ReportChartRow("M626", "OLED", "Lot 分布", (("当前批次", source),)),
    ]
    result = report_pdf.build_chart_report_pdf(
        rows, title="筛选报告", start_date=date(2026, 11, 1), end_date=date(2026, 12, 4),
        temp_root=tmp_path, products=("M626", "M678"), factories=("OLED",),
    )
    with pymupdf.open(stream=result, filetype="pdf") as document:
        assert len(document) == 2
        assert "筛选报告" in document[0].get_text()
        assert "21320" in document[0].get_text()
        assert len(document[0].get_image_info()) == 4
        assert "M678" in document[1].get_text()
    assert source.layout.title.text == "原图"
    assert list(tmp_path.iterdir()) == []


def test_export_download_is_bound_to_submitted_scope(monkeypatch):
    from app.components import report_export

    generated = []
    monkeypatch.setattr(report_export, "build_chart_report_pdf",
                        lambda rows, **kwargs: generated.append(list(rows)) or b"%PDF-test")
    app = AppTest.from_string("""
        from datetime import date
        import streamlit as st
        from app.components.report_export import render_report_pdf_export

        selection = st.selectbox("产品", ["M626", "M678"])
        render_report_pdf_export(
            key="report", title="测试报告", filename=f"{selection}.pdf",
            selection=selection, start_date=date(2026, 11, 1), end_date=date(2026, 12, 4),
            build_rows=lambda: [selection],
        )
    """).run()

    assert not app.exception and not generated and not app.get("download_button")
    app.button(key="report_generate").click().run()
    assert not app.exception and generated == [["M626"]]
    assert len(app.get("download_button")) == 1
    app.selectbox[0].set_value("M678").run()
    assert not app.exception and not app.get("download_button")
    assert generated == [["M626"]]


def test_image_renderer_failure_cleans_the_export_directory(tmp_path, monkeypatch):
    def fail(*, file, **kwargs):
        file[0].write_bytes(b"partial export")
        raise RuntimeError("renderer unavailable")

    monkeypatch.setattr(report_pdf.pio, "write_images", fail)
    rows = [report_pdf.ReportChartRow("M626", "", "月度趋势", (("趋势", go.Figure()),))]
    with pytest.raises(RuntimeError, match="renderer unavailable"):
        report_pdf.build_chart_report_pdf(
            rows, title="报表", start_date=date(2026, 11, 1), end_date=date(2026, 12, 4),
            temp_root=tmp_path,
        )
    assert list(tmp_path.iterdir()) == []
