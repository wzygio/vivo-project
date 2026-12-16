"""Stack published pass/fail counts and overlay the monthly and weekly pass rates."""

from __future__ import annotations

import math

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots


RATE_AXIS_MAX = 1.1
BAR_GAP = 0.2
BAR_TO_LINE_RATIO = 0.92
# At the chart's ~315 px plot height, smaller slices cannot contain a 12 px digit.
LABEL_HEIGHT_FRACTION = 0.04
WHITE_OUTLINE = "1px 1px white, 1px -1px white, -1px 1px white, -1px -1px white"

COUNT_SERIES = (
    ("达标项目数", "达标数", "#22796D"),
    ("预警项目数", "不达数", "#BF4538"),
)
PERIOD_STYLES = {
    "M": ("月度", "#F9A03F"),
    "W": ("周度", "#277DA1"),
}


def _number(value: object, *, percent: bool = False) -> float | None:
    if isinstance(value, str):
        value = value.strip()
        if value.endswith("%"):
            value = value[:-1]
            percent = True
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(numeric):
        return None
    return numeric / 100 if percent else numeric


def _count_axis_step(maximum: float) -> int:
    """Choose whole-number, round ticks at roughly the chart's original density."""
    rough_step = max(1, maximum / 9)
    magnitude = 10 ** math.floor(math.log10(rough_step))
    return next(factor * magnitude for factor in (1, 2, 5, 10) if factor * magnitude >= rough_step)


def _required_count_limit(totals: list[float | None], rates: list[float | None]) -> float:
    """Leave clearance under the line across the full width of each bar."""
    limit = 0.0
    half_width = (1 - BAR_GAP) / 2
    for index, (total, rate) in enumerate(zip(totals, rates)):
        if not total or rate is None or rate <= 0:
            continue
        # A descending segment can reach the bar's edge below its centre marker.
        lowest = rate
        for neighbor in (index - 1, index + 1):
            if 0 <= neighbor < len(rates) and rates[neighbor] is not None:
                lowest = min(lowest, rate + (rates[neighbor] - rate) * half_width)
        limit = max(limit, total * RATE_AXIS_MAX / (lowest * BAR_TO_LINE_RATIO))
    return limit


def _segment_label(count: float | None, other: float | None, limit: float, *, bottom: bool) -> str:
    if not count:
        return ""
    label = f"{count:,.0f}"
    # Segment centers are half the stack height apart. On very short stacks,
    # reserve digit-width spaces for the other label so the pair stays centered.
    if other and (count + other) / 2 < limit * LABEL_HEIGHT_FRACTION:
        space = "\u2007" * (len(f"{other:,.0f}") + 1)
        return label + space if bottom else space + label
    return label


def _add_count_bars(figure: go.Figure, rows: pd.DataFrame, periods: list[str], limit: float) -> None:
    # Never infer counts from the rounded rate. Even 100.00% can include failures.
    counts = [
        [_number(rows.at[row, period]) if row in rows.index else None for period in periods]
        for row, _, _ in COUNT_SERIES
    ]
    for index, (_, name, color) in enumerate(COUNT_SERIES):
        values = counts[index]
        labels = [_segment_label(value, other, limit, bottom=index == 0)
                  for value, other in zip(values, counts[1 - index])]
        thin = [value is not None and value < limit * LABEL_HEIGHT_FRACTION for value in values]
        figure.add_trace(go.Bar(
            x=periods, y=values, name=name, marker_color=color,
            text=labels, textposition="inside", insidetextanchor="middle", textangle=0,
            constraintext="none", cliponaxis=False,
            insidetextfont={
                "size": 12, "weight": 600,
                "color": [color if small else "white" for small in thin],
                "shadow": [WHITE_OUTLINE if small else "none" for small in thin],
            },
            hovertemplate=name + "：%{y:,.0f}<extra></extra>",
        ), secondary_y=False)


def create_capability_trend_chart(summary: pd.DataFrame, *, metric: str) -> go.Figure:
    """Preserve display order and never join a line across period types."""
    if metric not in {"cpk", "cpm"}:
        raise ValueError("Unsupported capability metric")
    figure = make_subplots(specs=[[{"secondary_y": True}]])
    periods = [column for column in summary.columns if str(column).startswith(tuple(PERIOD_STYLES))]
    rows = summary.set_index("指标") if "指标" in summary else pd.DataFrame()
    total_name, rate_name = f"{metric.upper()}总项目数", f"{metric.capitalize()}≥1.33达标率"
    rate_traces = []
    largest_total = 0.0
    required_limit = 0.0
    for prefix, (label, color) in PERIOD_STYLES.items():
        selected = [period for period in periods if str(period).startswith(prefix)]
        if not selected:
            continue
        totals = [_number(rows.at[total_name, period]) if total_name in rows.index else None for period in selected]
        largest_total = max(largest_total, max((total for total in totals if total is not None), default=0))
        rates = [
            1.0 if total == 0 else (_number(rows.at[rate_name, period]) if rate_name in rows.index else None)
            for period, total in zip(selected, totals)
        ]
        required_limit = max(required_limit, _required_count_limit(totals, rates))
        rate_traces.append(go.Scatter(
            x=selected, y=rates, name=f"{label}达标率", mode="lines+markers+text",
            text=[f"{rate:.2%}" if rate is not None else "" for rate in rates],
            textposition="top center", textfont={"size": 11},
            connectgaps=False, line={"color": color, "width": 3},
            marker={"size": 7},
            customdata=totals,
            hovertemplate="总项目数：%{customdata:,.0f}<br>达标率：%{y:.2%}<extra></extra>",
        ))
        for period, total in zip(selected, totals):
            if total == 0:
                figure.add_annotation(
                    x=period, y=0, yshift=3, yanchor="bottom", text="0",
                    showarrow=False, font={"size": 11},
                )
    figure.update_xaxes(type="category", categoryorder="array", categoryarray=periods, title=None)
    count_axis = {"title_text": "总项目数", "rangemode": "tozero"}
    upper_tick = 0
    if largest_total:
        step = _count_axis_step(largest_total)
        if required_limit > 12 * step:
            step = _count_axis_step(required_limit)
        upper_tick = max(math.floor(largest_total / step) + 1, math.ceil(required_limit / step)) * step
        count_axis.update(range=[0, upper_tick], autorange=False, tick0=0, dtick=step, tickmode="linear")
    if periods:
        _add_count_bars(figure, rows, periods, upper_tick)
    for trace in rate_traces:
        figure.add_trace(trace, secondary_y=True)
    figure.update_yaxes(**count_axis, secondary_y=False)
    figure.update_yaxes(title_text="达标率", tickformat=".0%", range=[0, RATE_AXIS_MAX], secondary_y=True)
    figure.update_layout(
        barmode="stack", bargap=BAR_GAP, height=440, margin={"t": 20, "b": 75, "l": 55, "r": 55},
        legend={"orientation": "h", "y": -0.2, "traceorder": "normal"}, hovermode="x unified",
    )
    return figure
