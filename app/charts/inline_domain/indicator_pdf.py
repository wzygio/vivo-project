"""Inline report layout entry point and SPC chart styling."""

import plotly.graph_objects as go

from app.charts.report_pdf import IndicatorPdfReport

__all__ = ["IndicatorPdfReport", "format_spc_pdf_figure"]


def format_spc_pdf_figure(source: go.Figure, title: str) -> go.Figure:
    """Apply the PDF style to a copy of the figure."""
    figure = go.Figure(source)
    figure.update_layout(
        template="plotly_white",
        title={"text": title, "font": {"size": 17}},
        font={"family": "Microsoft YaHei, Noto Sans CJK SC, Arial", "size": 13},
        paper_bgcolor="white", plot_bgcolor="white",
        margin={"l": 65, "r": 30, "t": 65, "b": 120},
        legend={"orientation": "h", "yanchor": "top", "y": -0.4,
                "xanchor": "left", "x": 0, "font": {"size": 10}},
    )
    figure.update_xaxes(title_standoff=8)
    return figure
