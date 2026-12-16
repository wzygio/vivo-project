import pandas as pd
import pytest

from app.charts.alert_domain.capability_trend_chart import create_capability_trend_chart
from src.alert_domain.core.capability.cpk_summary import build_cpk_summary_from_records, capability_summary_columns


@pytest.mark.parametrize("metric", ["cpk", "cpm"])
def test_counts_and_rates_have_separate_axes_and_period_type_lines(metric):
    summary = pd.DataFrame({
        "指标": [f"{metric.upper()}总项目数", "达标项目数", "预警项目数", f"{metric.capitalize()}≥1.33达标率"],
        "Y26": [1000, 900, 100, "90.00%"], "Q4": [30, 24, 6, ".8"],
        "M9": [10, 9, 1, "90%"], "M10": [20, 15, 5, "75%"], "M11": [0, 0, 0, "0%"],
        "W44": [5, 4, 1, ".8"], "W45": ["—", "—", "—", "—"],
        "W46": [6, 3, 3, "50%"], "W47": [0, 0, 0, "100%"],
    })
    figure = create_capability_trend_chart(summary, metric=metric)
    bars = [trace for trace in figure.data if trace.type == "bar"]
    lines = [trace for trace in figure.data if trace.type == "scatter"]
    assert figure.layout.barmode == "stack"
    assert [bar.name for bar in bars] == ["达标数", "不达数"]
    assert [line.name for line in lines] == ["月度达标率", "周度达标率"]
    assert len({trace.marker.color for trace in bars}) == 2
    assert all(trace.textposition == "inside" and trace.insidetextanchor == "middle" for trace in bars)
    assert all(trace.textangle == 0 and trace.constraintext == "none" for trace in bars)
    assert all(trace.yaxis == "y" for trace in bars)
    assert all(trace.yaxis == "y2" for trace in lines)
    assert [list(trace.x) for trace in lines] == [["M9", "M10", "M11"], ["W44", "W45", "W46", "W47"]]
    assert list(lines[0].y) == [.9, .75, 1]
    assert list(lines[1].y) == [.8, None, .5, 1]
    assert list(bars[0].x) == list(bars[1].x) == ["M9", "M10", "M11", "W44", "W45", "W46", "W47"]
    assert list(bars[0].y) == [9, 15, 0, 4, None, 3, 0]
    assert list(bars[1].y) == [1, 5, 0, 1, None, 3, 0]
    assert list(bars[0].text) == ["9", "15", "", "4", "", "3", ""]
    assert list(bars[1].text) == ["1", "5", "", "1", "", "3", ""]
    assert list(lines[0].customdata) == [10, 20, 0]
    assert list(lines[1].customdata) == [5, None, 6, 0]
    assert all("总项目数" in trace.hovertemplate for trace in lines)
    assert [(label.x, label.text) for label in figure.layout.annotations] == [("M11", "0"), ("W47", "0")]
    assert list(lines[1].text) == ["80.00%", "", "50.00%", "100.00%"]
    assert all(trace.connectgaps is False for trace in lines)
    assert list(figure.layout.xaxis.categoryarray) == list(summary.drop(columns=["Y26", "Q4"]).columns[1:])
    assert figure.layout.yaxis.range == (0, 35)
    assert figure.layout.yaxis.dtick == 5
    assert figure.layout.yaxis.autorange is False


@pytest.mark.parametrize("metric", ["cpk", "cpm"])
def test_z571_bars_clear_the_rate_line_with_round_ticks(metric):
    summary = pd.DataFrame({
        "指标": [f"{metric.upper()}总项目数", "达标项目数", "预警项目数", f"{metric.capitalize()}≥1.33达标率"],
        "Y26": [82, 69, 13, "84.15%"], "M9": [21, 21, 0, "100%"],
        "M10": [82, 70, 12, "85.37%"], "M11": [34, 33, 1, "97.06%"],
    })
    figure = create_capability_trend_chart(summary, metric=metric)
    assert figure.layout.yaxis.range == (0, 120)
    assert figure.layout.yaxis.dtick == 10
    assert figure.layout.yaxis2.range == (0, 1.1)
    assert 82 / 120 < .8415 / 1.1 - .05
    passed, failed, _ = figure.data
    assert [a + b for a, b in zip(passed.y, failed.y)] == [21, 82, 34]
    assert list(passed.text) == ["21", "70", "33"]
    assert list(failed.text) == ["", "12", "1"]


@pytest.mark.parametrize("total", [60, 62])
def test_count_axis_leaves_space_above_z622_like_totals(total):
    summary = pd.DataFrame({"指标": ["CPM总项目数", "Cpm≥1.33达标率"], "M11": [total, "100.00%"]})
    figure = create_capability_trend_chart(summary, metric="cpm")
    assert figure.layout.yaxis.range == (0, 80)
    assert figure.layout.yaxis.dtick == 10
    assert total / figure.layout.yaxis.range[1] < 1 / figure.layout.yaxis2.range[1]


def test_descending_line_clears_bar_edge_and_zero_rate_does_not_divide_by_zero():
    summary = pd.DataFrame({
        "指标": ["CPK总项目数", "Cpk≥1.33达标率"],
        "M1": [80, "100%"], "M2": [10, "0%"], "M3": ["—", "—"],
    })
    figure = create_capability_trend_chart(summary, metric="cpk")
    axis = figure.layout.yaxis
    assert 80 / axis.range[1] < .6 / figure.layout.yaxis2.range[1]
    assert axis.range[1] % axis.dtick == 0


@pytest.mark.parametrize("metric", ["cpk", "cpm"])
def test_product_charts_render_after_summary_with_unique_keys(monkeypatch, metric):
    from contextlib import nullcontext

    from app.sections.alert_domain.capability import cpk_monitor_dashboard as ui
    from src.alert_domain.application.capability.views import CpkMonitorViewModel

    calls, headings, styles = [], [], []
    expanders, tab_labels = [], []
    def expander(label, *, expanded):
        expanders.append((label, expanded))
        return nullcontext()

    def tabs(labels):
        tab_labels.extend(labels)
        return [nullcontext() for _ in labels]

    monkeypatch.setattr(ui.st, "markdown", headings.append)
    monkeypatch.setattr(ui.st, "html", styles.append)
    monkeypatch.setattr(ui.st, "dataframe", lambda *args, **kwargs: None)
    monkeypatch.setattr(ui.st, "query_params", {})
    monkeypatch.setattr(ui.st, "plotly_chart", lambda figure, **kwargs: calls.append((figure, kwargs)))
    monkeypatch.setattr(ui.st, "expander", expander)
    monkeypatch.setattr(ui.st, "tabs", tabs)
    monkeypatch.setattr(ui, "get_product_label_formatter", lambda: lambda product: product)
    def summary(total):
        return pd.DataFrame({"指标": [f"{metric.upper()}总项目数", "达标项目数", "预警项目数", f"{metric.capitalize()}≥1.33达标率"],
                             "W46": [total, total, 0, "100%"]})
    view = CpkMonitorViewModel(summary(30), pd.DataFrame(),
                               product_summary_dfs={"M626": summary(10), "M678": summary(20)})
    ui.render_capability_monitor_results(view, metric=metric)
    assert len(calls) == 3
    assert len(styles) == 1 and f"st-key-{metric}_monitor_pass_rate_chart" in styles[0]
    assert len({options["key"] for _, options in calls}) == 3
    assert all(figure.layout.barmode == "stack" for figure, _ in calls)
    assert all([trace.name for trace in figure.data if trace.type == "bar"] == ["达标数", "不达数"]
               for figure, _ in calls)
    assert [list(figure.data[0].y) for figure, _ in calls] == [[30], [10], [20]]
    assert all(options["config"]["scrollZoom"] is False for _, options in calls)
    assert headings[-1] == "#### 全产品汇总趋势图"
    assert expanders == [("各产品趋势图", False)]
    assert tab_labels == ["M626", "M678"]


@pytest.mark.parametrize("metric", ["cpk", "cpm"])
def test_stack_uses_supplied_counts_and_retains_empty_and_zero_periods(metric):
    summary = pd.DataFrame({
        "指标": [f"{metric.upper()}总项目数", "达标项目数", "预警项目数", f"{metric.capitalize()}≥1.33达标率"],
        "M4": [20001, 20000, 1, "100.00%"], "M5": [5, 0, 5, "0.00%"],
        "M6": [0, 0, 0, "100.00%"], "M7": ["—", "—", "—", "—"],
    })
    original = summary.copy(deep=True)
    figure = create_capability_trend_chart(summary, metric=metric)
    passed, failed, rates = figure.data
    # Rounding the published rate must never erase an actual failed project.
    assert list(passed.y) == [20000, 0, 0, None]
    assert list(failed.y) == [1, 5, 0, None]
    assert list(rates.y) == [1, 0, 1, None]
    assert passed.text[0] == "20,000" and failed.text[0] == "1"
    assert [(a.x, a.text) for a in figure.layout.annotations if a.text == "0"] == [("M6", "0")]
    pd.testing.assert_frame_equal(summary, original)


def test_unavailable_counts_do_not_become_failures_or_passes():
    summary = pd.DataFrame({
        "指标": ["CPK总项目数", "达标项目数", "预警项目数", "Cpk≥1.33达标率"],
        "W40": [30, "—", "—", "—"], "W41": ["—", "—", "—", "—"],
    })
    figure = create_capability_trend_chart(summary, metric="cpk")
    assert all(list(trace.y) == [None, None] for trace in figure.data)
    assert all(list(trace.text) == ["", ""] for trace in figure.data)
    assert not figure.layout.annotations

@pytest.mark.parametrize("metric", ["cpk", "cpm"])
def test_tiny_stacks_keep_real_heights_and_readable_labels(metric):
    summary = pd.DataFrame({
        "指标": [f"{metric.upper()}总项目数", "达标项目数", "预警项目数", f"{metric.capitalize()}≥1.33达标率"],
        "M1": [410, 409, 1, "99.76%"], "W1": [3, 2, 1, "66.67%"],
        "W2": [1, 1, 0, "100%"], "W3": [0, 0, 0, "100%"],
    })
    figure = create_capability_trend_chart(summary, metric=metric)
    passed, failed = figure.data[:2]
    assert list(passed.y) == [409, 2, 1, 0]
    assert list(failed.y) == [1, 1, 0, 0]
    assert [label.strip() for label in passed.text] == ["409", "2", "1", ""]
    assert [label.strip() for label in failed.text] == ["1", "1", "", ""]
    assert passed.insidetextfont.color[0] == "white"
    assert failed.insidetextfont.color[0] == failed.marker.color
    assert passed.text[2] == "1"  # Nothing to separate when the other segment is zero.

@pytest.mark.parametrize("metric", ["cpk", "cpm"])
def test_real_summary_keeps_the_first_monitored_month_and_excludes_annual_totals_from_stacks(metric):
    records = pd.DataFrame([
        ["A", "SPC", "ALL", "年度", "2026", "Y26", 1000, .98, 980, 20],
        ["B", "SPC", "ALL", "年度", "2026", "Y26", 2000, .96, 1920, 80],
        ["A", "SPC", "ALL", "月度", "2025-12", "M12", 20, .9, 18, 2],
        ["A", "SPC", "ALL", "月度", "2026-01", "M1", 10, .8, 8, 2],
        ["B", "SPC", "ALL", "月度", "2026-01", "M1", 30, 1., 30, 0],
    ], columns=capability_summary_columns(metric))
    summary = build_cpk_summary_from_records(
        records, expected_products=("A", "B"), end_date=pd.Timestamp("2026-01-20"), week_count=4, metric=metric,
    )
    figure = create_capability_trend_chart(summary, metric=metric)
    passed, failed, months, weeks = figure.data
    assert summary["Y26"].iloc[0] == 3000
    assert months.x == ("M12 (2025)", "M1 (2026)")
    assert months.y == (.9, .95)
    assert len(weeks.x) == 4
    assert passed.x == failed.x == months.x + weeks.x
    assert passed.y == (18, 38, None, None, None, None)
    assert failed.y == (2, 2, None, None, None, None)
    assert 40 < figure.layout.yaxis.range[1] < 100
