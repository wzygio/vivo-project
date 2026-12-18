"""Render Plotly chart rows into a self-contained landscape A3 PDF."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory

import plotly.graph_objects as go
import plotly.io as pio
import pymupdf

PAGE_WIDTH, PAGE_HEIGHT = 1191, 842
MARGIN = 32
CHART_GAP = 12
CHART_WIDTH = (PAGE_WIDTH - 2 * MARGIN - 2 * CHART_GAP) / 3
CHART_HEIGHT = CHART_WIDTH * 460 / 600
ROW_HEIGHT = 340
FONT_NAME = "indicator-report-font"
INK = (0.18, 0.24, 0.33)
MUTED = (0.42, 0.47, 0.54)
MAX_REPORT_BYTES = 200 * 1024 * 1024
ROWS_PER_BATCH = 8


class ReportExportError(ValueError):
    """A limitation that can be shown to the report user."""


@dataclass(frozen=True)
class ReportChartRow:
    product: str
    factory: str
    title: str
    figures: tuple[tuple[str, go.Figure], ...]


class IndicatorPdfReport:
    """Write embedded images and an embedded CJK font into the supplied document."""

    def __init__(
        self,
        document: pymupdf.Document,
        start_date: date | None = None,
        end_date: date | None = None,
        *,
        report_name: str = "AOI_RS",
        title: str | None = None,
        period_label: str = "",
    ) -> None:
        self.document = document
        self.report_name = report_name
        self.title = title or f"{report_name}监控报表"
        if not period_label and (start_date is None or end_date is None):
            raise ValueError("A report period or explicit label is required")
        self.period = period_label or f"报表期间：{start_date} ~ {end_date}"
        self.font = pymupdf.Font("cjk")
        self._scope: tuple[str, str] | None = None
        self._page_number: int | None = None
        self._row_count = 0

    def _text(
        self, page: pymupdf.Page, rect: pymupdf.Rect, text: str, size: int = 13
    ) -> None:
        for font_size in range(size, 7, -1):
            remaining = page.insert_textbox(
                rect, text, fontname=FONT_NAME, fontsize=font_size, color=INK
            )
            if remaining >= 0:
                return
        raise ValueError("Report heading does not fit the PDF layout")

    def new_page(self, subtitle: str) -> pymupdf.Page:
        page = self.document.new_page(width=PAGE_WIDTH, height=PAGE_HEIGHT)
        page.insert_font(fontname=FONT_NAME, fontbuffer=self.font.buffer)
        self._text(
            page,
            pymupdf.Rect(MARGIN, 22, PAGE_WIDTH - MARGIN, 58),
            self.title,
            size=24,
        )
        self._text(
            page,
            pymupdf.Rect(MARGIN, 62, PAGE_WIDTH - MARGIN, 92),
            f"{subtitle}    |    {self.period}",
            size=12,
        )
        self._page_number = page.number
        self._scope = None
        self._row_count = 0
        return page

    def append_indicator(
        self, *, product: str, factory: str, title: str, images: Sequence[Path]
    ) -> None:
        if len(images) != 3:
            raise ValueError("Each report row must contain exactly three images")
        self.append_chart_row(product=product, factory=factory, title=title, images=images)

    def append_chart_row(
        self, *, product: str, factory: str, title: str, images: Sequence[Path]
    ) -> None:
        if not 1 <= len(images) <= 3:
            raise ValueError("Each report row must contain one to three images")
        scope = (product, factory)
        if scope != self._scope or self._row_count == 2:
            subtitle = f"产品：{product}"
            if factory:
                subtitle += f"    厂别：{factory}"
            self.new_page(subtitle)
            self._scope = scope
        page = self.document[self._page_number]
        top = 105 + self._row_count * ROW_HEIGHT
        band = pymupdf.Rect(MARGIN, top, PAGE_WIDTH - MARGIN, top + 31)
        page.draw_rect(band, color=None, fill=(0.94, 0.96, 0.98))
        self._text(page, band + (8, 4, -8, 0), title)
        image_top = top + 38
        chart_width = (PAGE_WIDTH - 2 * MARGIN - (len(images) - 1) * CHART_GAP) / len(images)
        for index, path in enumerate(images):
            left = MARGIN + index * (chart_width + CHART_GAP)
            rect = pymupdf.Rect(
                left, image_top, left + chart_width, image_top + CHART_HEIGHT
            )
            page.insert_image(rect, filename=str(path))
        self._row_count += 1

    def append_empty_products(
        self, products: Sequence[str], factories: Sequence[str]
    ) -> None:
        # Empty products stay visible in the report rather than silently disappearing.
        for offset in range(0, len(products), 18):
            page = self.new_page("数据范围说明")
            self._text(
                page,
                pymupdf.Rect(MARGIN, 110, PAGE_WIDTH - MARGIN, 150),
                f"以下产品在所选厂别（{'、'.join(factories)}）及报表期间内暂无可展示数据：",
            )
            for index, product in enumerate(products[offset : offset + 18]):
                top = 164 + index * 30
                self._text(
                    page,
                    pymupdf.Rect(MARGIN, top, PAGE_WIDTH - MARGIN, top + 28),
                    product,
                )

    def to_bytes(self) -> bytes:
        for page in self.document:
            page.insert_text(
                (MARGIN, PAGE_HEIGHT - 25),
                f"{self.report_name}    |    {page.number + 1} / {len(self.document)}",
                fontname=FONT_NAME,
                fontsize=10,
                color=MUTED,
            )
        self.document.set_metadata({"title": self.title, "subject": self.period})
        self.document.subset_fonts()
        return self.document.tobytes(garbage=4, deflate=True)


def _export_figure(source: go.Figure, title: str) -> go.Figure:
    """Apply readable PDF typography without modifying the displayed figure."""
    figure = go.Figure(source)
    figure.update_layout(
        title={"text": title, "font": {"size": 19}},
        font={"family": "Microsoft YaHei, Noto Sans CJK SC, Arial", "size": 14},
        paper_bgcolor="white", plot_bgcolor="white",
        margin={"l": 65, "r": 50, "t": 65, "b": 105},
    )
    return figure


def append_chart_rows(
    writer: IndicatorPdfReport, rows: Iterable[ReportChartRow], *, temp_root: Path,
) -> set[str]:
    """Render in bounded batches and release images before adding other sections."""
    temp_root.mkdir(parents=True, exist_ok=True)
    pending = iter(rows)
    with TemporaryDirectory(prefix="report_export_", dir=temp_root) as path:
        image_bytes = 0
        exported_products: set[str] = set()
        while batch := list(islice(pending, ROWS_PER_BATCH)):
            figures = []
            widths = []
            for row in batch:
                if not 1 <= len(row.figures) <= 3:
                    raise ValueError("Each report row must contain one to three figures")
                figures.extend(_export_figure(figure, label) for label, figure in row.figures)
                widths.extend([{1: 1838, 2: 909, 3: 600}[len(row.figures)]] * len(row.figures))
            images = [Path(path) / f"{index}.png" for index in range(len(figures))]
            pio.write_images(fig=figures, file=images, format="png", width=widths, height=460, scale=2)
            image_bytes += sum(image.stat().st_size for image in images)
            if image_bytes > MAX_REPORT_BYTES:
                raise ReportExportError("报告过大，请缩小筛选范围后重试。")
            offset = 0
            for row in batch:
                end = offset + len(row.figures)
                writer.append_chart_row(product=row.product, factory=row.factory, title=row.title,
                                        images=images[offset:end])
                exported_products.add(row.product)
                offset = end
            for image in images:
                image.unlink()
        return exported_products


def build_chart_report_pdf(
    rows: Iterable[ReportChartRow], *, title: str, start_date: date, end_date: date, temp_root: Path,
    products: Sequence[str] = (), factories: Sequence[str] = (),
) -> bytes:
    """Batch-render the selected figures and embed the images before cleanup."""
    with pymupdf.open() as document:
        writer = IndicatorPdfReport(document, start_date, end_date, report_name=title, title=title)
        exported_products = append_chart_rows(writer, rows, temp_root=temp_root)
        if not len(document):
            raise ReportExportError("当前筛选条件下暂无可导出的图像。")
        writer.append_empty_products([product for product in products if product not in exported_products], factories)
        result = writer.to_bytes()
        if len(result) > MAX_REPORT_BYTES:
            raise ReportExportError("报告过大，请缩小筛选范围后重试。")
        return result
