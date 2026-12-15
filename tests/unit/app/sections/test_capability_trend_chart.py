import pandas as pd
import pytest

from app.charts.alert_domain.capability_trend_chart import create_capability_trend_chart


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
    assert len(bars) == len(lines) == 2
    assert len({trace.marker.color for trace in bars}) == 2
    assert all(trace.yaxis == "y" for trace in bars)
    assert all(trace.yaxis == "y2" for trace in lines)
    assert [list(trace.x) for trace in lines] == [["M9", "M10", "M11"], ["W44", "W45", "W46", "W47"]]
    assert list(lines[0].y) == [.9, .75, 1]
    assert list(lines[1].y) == [.8, None, .5, 1]
    assert list(bars[0].text) == ["10", "20", ""]
    assert list(bars[1].text) == ["5", "", "6", ""]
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
        "指标": [f"{metric.upper()}总项目数", f"{metric.capitalize()}≥1.33达标率"],
        "Y26": [82, "84.15%"], "M9": [21, "100%"], "M10": [82, "85.37%"], "M11": [34, "97.06%"],
    })
    figure = create_capability_trend_chart(summary, metric=metric)
    assert figure.layout.yaxis.range == (0, 120)
    assert figure.layout.yaxis.dtick == 10
    assert figure.layout.yaxis2.range == (0, 1.1)
    assert 82 / 120 < .8415 / 1.1 - .05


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

    calls, headings = [], []
    expanders, tab_labels = [], []
    def expander(label, *, expanded):
        expanders.append((label, expanded))
        return nullcontext()

    def tabs(labels):
        tab_labels.extend(labels)
        return [nullcontext() for _ in labels]

    monkeypatch.setattr(ui.st, "markdown", headings.append)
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
    assert len({options["key"] for _, options in calls}) == 3
    assert [list(figure.data[0].y) for figure, _ in calls] == [[30], [10], [20]]
    assert all(options["config"]["scrollZoom"] is False for _, options in calls)
    assert headings[-1] == "#### 全产品汇总趋势图"
    assert expanders == [("各产品趋势图", False)]
    assert tab_labels == ["M626", "M678"]

