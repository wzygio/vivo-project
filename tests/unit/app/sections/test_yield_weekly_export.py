from datetime import date
from io import BytesIO

import pandas as pd
from PIL import Image
from pptx import Presentation
from pptx.enum.shapes import MSO_SHAPE_TYPE
from pptx.util import Pt
from streamlit.testing.v1 import AppTest

from app.charts.yield_domain import weekly_ppt
from app.sections.yield_domain import weekly_export
from src.yield_domain.application.weekly_report import ReportWeek, WeeklyPublicationUnavailable


def test_static_chart_windows_match_dashboard_windows():
    windows = {
        "monthly": ("2026-08", "2026-09", "2026-10", "2026-11"),
        "weekly": ("2026-W45", "2026-W46", "2026-W47", "2026-W48"),
        "daily": tuple(f"2026-11-{day}" for day in range(15, 25)),
    }
    trends = {
        key: pd.DataFrame({
            "time_period": periods, "defect_group": "Group A", "defect_rate": 0.02, "total_panels": 100,
        })
        for key, periods in windows.items()
    }
    month, week, day = weekly_ppt._static_charts(trends)
    for fig, (key, limit) in zip((month, week, day), (("monthly", 3), ("weekly", 3), ("daily", 7))):
        assert tuple(fig.data[0].x) == windows[key][-limit:]
        assert list(fig.data[0].y) == [0.02] * limit
        assert tuple(fig.layout.yaxis.range) == (0, 0.024)


def test_export_group_colors_and_daily_legend_match_dashboard():
    expected = {"Array_Line": "#1930ff", "Array_Mura": "#ff8700", "Array_Pixel": "#6fb9ff",
                "OLED_Mura": "#c9c7c7", "TP 容值NG": "#ffd16a", "TP_Short NG": "#6d3fc0"}
    frame = pd.DataFrame({"defect_group": list(expected), "time_period": "P1", "defect_rate": 0.01})
    figures = weekly_ppt._static_charts(dict.fromkeys(("monthly", "weekly", "daily"), frame))
    for figure in figures:
        assert {bar.name: bar.marker.color for bar in figure.select_traces(dict(type="bar"))} == expected
    assert len({figure.layout.width for figure in figures}) == 1
    month, week, day = figures
    assert not month.layout.showlegend and not week.layout.showlegend and day.layout.showlegend
    assert (day.layout.legend.orientation, day.layout.legend.xanchor) == ("v", "left")
    assert day.layout.legend.x > 1
    assert all(bar.width == 0.7 for bar in day.select_traces(dict(type="bar")))


def test_summary_rate_requires_target_iso_year_week_and_positive_throughput():
    weekly = pd.DataFrame({
        "time_period": ["2025-W01", "2026-W01"], "total_panels": [100, 0],
        "defect_rate": [0.05, 0.0],
    })
    assert weekly_ppt._weekly_rate_text({"weekly": weekly}, "2026-W01") == "暂无数据"
    assert weekly_ppt._weekly_rate_text({"weekly": weekly}, "2026-W02") == "暂无数据"


def test_deck_preserves_cover_and_fills_two_product_slots(monkeypatch, tmp_path):
    template = Presentation()
    layout = template.slide_layouts[6]
    cover, body, example = [template.slides.add_slide(layout) for _ in range(3)]
    for slide, label in [(cover, "封面"), (example, "样例")]:
        slide.shapes.add_textbox(Pt(0), Pt(0), Pt(500), Pt(30)).text = label
    for index, (title, summary, chart) in enumerate(weekly_ppt._SLOT_NAMES):
        top = 10 + index * 230
        for name, y, height in [(title, top, 20), (summary, top + 20, 20), (chart, top + 40, 180)]:
            shape = body.shapes.add_textbox(Pt(0), Pt(y), Pt(600), Pt(height))
            shape.name, shape.text = name, "{placeholder}"
    template_bytes = BytesIO()
    template.save(template_bytes)
    png = BytesIO()
    Image.new("RGB", (20, 10), "white").save(png, format="PNG")
    monkeypatch.setattr(weekly_ppt, "_render_charts", lambda figures, _: [png.getvalue()] * len(figures))

    conclusions = {"A": "正常", "B": "CODE-规则", "C": "LOT-CODE超规"}
    weekly = pd.DataFrame({
        "time_period": ["2026-W47", "2026-W47", "2026-W48"],
        "total_panels": [10000, 10000, 10000], "defect_rate": [0.0123, 0.0138, 0.07],
        "defect_group": ["G1", "G2", "G1"],
    })
    trends = {"A": {"weekly_full": weekly}, "B": {"weekly": weekly.assign(defect_rate=0)}, "C": None}
    rates = {"A": "2.61%", "B": "0.00%", "C": "暂无数据"}
    result = weekly_ppt.build_weekly_yield_ppt(
        conclusions, trends, week_label="2026-W47",
        template_bytes=template_bytes.getvalue(), temp_root=tmp_path,
    )
    slides = Presentation(BytesIO(result)).slides

    assert len(slides) == 3
    assert slides[0]._element.xml == cover._element.xml
    for slide, products in [(slides[1], ("A", "B")), (slides[2], ("C",))]:
        texts = {shape.text for shape in slide.shapes if shape.has_text_frame}
        assert texts == {
            text for product in products
            for text in (f"{product}不良率", f"{product} - 2026-W47不良率{rates[product]}，{conclusions[product]}")
        }
        assert sum(shape.shape_type == MSO_SHAPE_TYPE.PICTURE for shape in slide.shapes) == 3 * len(products)


def _export_app():
    from app.sections.yield_domain.weekly_export import render_yield_weekly_export

    render_yield_weekly_export()


def test_optional_data_workbooks_can_be_missing_and_invalidate_on_first_write(tmp_path, monkeypatch):
    loader = weekly_export.ConfigLoader
    monkeypatch.setattr(loader, "get_domain_resource_path", lambda domain, key: tmp_path / f"{key}.xlsx")
    monkeypatch.setattr(loader, "get_domain_config_paths", lambda *_: ())
    monkeypatch.setattr(weekly_export, "build_yield_source_signature", lambda product: product)
    (tmp_path / "weekly_ppt_template.xlsx").touch()

    before = weekly_export._input_revision(("Z622",))
    (tmp_path / "lot_oos_results.xlsx").touch()

    assert weekly_export._input_revision(("Z622",)) != before


def test_product_picker_controls_generation_and_invalidates_previous_download(monkeypatch):
    enabled = ("M626", "M678", "Z517")
    monkeypatch.setattr(weekly_export.ConfigLoader, "get_enabled_products", lambda **_: enabled)
    monkeypatch.setattr(weekly_export, "_input_revision", lambda _: ("v1",))
    calls = []

    def generate(*, selected_products, db_manager):
        calls.append(selected_products)
        return weekly_export.WeeklyYieldExport(ReportWeek.previous(), selected_products, b"pptx", ("v1",))

    monkeypatch.setattr(weekly_export, "generate_weekly_yield_export", generate)
    app = AppTest.from_function(_export_app).run()
    for i, (selection, expected) in enumerate([
        (["Z517"], ("Z517",)),
        (["Z517", "M626"], ("M626", "Z517")),
        ([], enabled),
    ]):
        app.multiselect(key="yield_weekly_products").set_value(selection).run()
        assert not app.exception and not app.get("download_button")
        assert len(calls) == i
        app.button(key="yield_weekly_generate").click().run()
        assert calls[-1] == expected
        assert app.get("download_button")


def test_download_follows_success_and_is_removed_after_failure(monkeypatch):
    products = ["M678", "Z622"]
    monkeypatch.setattr(weekly_export.ConfigLoader, "get_enabled_products", lambda **_: products)
    monkeypatch.setattr(weekly_export, "_input_revision", lambda _: ("v1",))
    calls = []

    def generate(**kwargs):
        calls.append(kwargs)
        if len(calls) > 1:
            raise ValueError("internal path")
        return weekly_export.WeeklyYieldExport(ReportWeek.previous(), tuple(products), b"pptx", ("v1",))

    monkeypatch.setattr(weekly_export, "generate_weekly_yield_export", generate)
    app = AppTest.from_function(_export_app).run()
    assert not calls
    assert not app.get("download_button")

    app.button(key="yield_weekly_generate").click().run()
    assert len(calls) == 1
    assert len(app.get("download_button")) == 1

    app.button(key="yield_weekly_generate").click().run()
    assert len(calls) == 2
    assert not app.exception
    assert not app.get("download_button")
    assert [error.value for error in app.error] == ["良率周报生成失败，请稍后重试。"]

    products.clear()
    app.run()
    assert [item.value for item in app.info] == ["暂无可导出的产品。"]
    assert not app.button


def test_stale_publication_identifies_blocking_product(monkeypatch):
    monkeypatch.setattr(weekly_export.ConfigLoader, "get_enabled_products", lambda **_: ["M626", "M678"])

    def generate(**kwargs):
        raise WeeklyPublicationUnavailable("M678", "trend", "stale")

    monkeypatch.setattr(weekly_export, "generate_weekly_yield_export", generate)
    app = AppTest.from_function(_export_app).run()
    app.button(key="yield_weekly_generate").click().run()

    assert not app.exception
    assert not app.get("download_button")
    assert [error.value for error in app.error] == [
        "良率周报无法生成。M678 的趋势预警已过期或与当前配置不一致，请在重新发布后导出。",
    ]


def test_old_download_is_cleared_when_enabled_scope_changes(monkeypatch):
    products = ["M678", "Z622"]
    monkeypatch.setattr(weekly_export.ConfigLoader, "get_enabled_products", lambda **_: products)
    monkeypatch.setattr(weekly_export, "_input_revision", lambda _: ("v1",))
    monkeypatch.setattr(
        weekly_export, "generate_weekly_yield_export",
        lambda **_: weekly_export.WeeklyYieldExport(ReportWeek.previous(), tuple(products), b"pptx", ("v1",)),
    )
    app = AppTest.from_function(_export_app).run()
    app.button(key="yield_weekly_generate").click().run()
    assert len(app.get("download_button")) == 1

    products.pop()
    app.run()
    assert not app.get("download_button")


def test_old_download_is_cleared_when_a_workbook_changes(monkeypatch):
    products = ("M678", "Z622")
    versions = ["v1"]
    monkeypatch.setattr(weekly_export.ConfigLoader, "get_enabled_products", lambda **_: products)
    monkeypatch.setattr(weekly_export, "_input_revision", lambda _: tuple(versions))
    monkeypatch.setattr(
        weekly_export, "generate_weekly_yield_export",
        lambda **_: weekly_export.WeeklyYieldExport(ReportWeek.previous(), products, b"pptx", tuple(versions)),
    )
    app = AppTest.from_function(_export_app).run()
    app.button(key="yield_weekly_generate").click().run()
    assert len(app.get("download_button")) == 1

    versions[0] = "v2"
    app.run()
    assert not app.get("download_button")
    assert [item.value for item in app.info] == ["周报数据已更新，请重新生成。"]
