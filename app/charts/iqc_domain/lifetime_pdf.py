"""Lifetime PDF built solely from the report's anonymous measurement projection."""

from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pandas as pd
import pymupdf

from app.charts.iqc_domain.lifetime import build_screen_chart, ordered_screens, screen_metrics
from app.charts.report_pdf import (
    FONT_NAME, INK, MARGIN, MAX_REPORT_BYTES, PAGE_WIDTH, IndicatorPdfReport,
    ReportChartRow, ReportExportError, append_chart_rows,
)
from src.iqc_domain.core.lifetime.alerts import evaluate_lifetime_specs
from src.iqc_domain.core.lifetime.report import BATCH_COLUMN, REPORT_FIELDS

GROUP = ['产品型号', BATCH_COLUMN]
DETAIL_ROWS = 34
SUMMARY_ROWS = 25
TITLE = '寿命测试报表'


def _chart_rows(frame: pd.DataFrame, specs: dict[tuple[str, str], float]) -> Iterator[ReportChartRow]:
    for (product, batch), scope in frame.groupby(GROUP, sort=True):
        points = evaluate_lifetime_specs(scope, specs)
        for screen in ordered_screens(scope):
            group = scope.loc[scope['测试画面'].eq(screen)]
            figures = []
            for metric in screen_metrics(screen):
                figure = build_screen_chart(group, metric, specs, points)
                if figure is None:
                    continue
                figure.update_layout(
                    legend=dict(y=-0.25, yanchor='top', font_size=12, title_font_size=12),
                    xaxis_title_standoff=8, yaxis_title_standoff=8,
                )
                figures.append((metric, figure))
            if figures:
                title = (f'{BATCH_COLUMN}  {batch}     |     {screen} 画面     |     '
                         f'{group["样品编号"].nunique()} 个样品    ·    {len(group)} 个测点')
                yield ReportChartRow(product, '', title, tuple(figures))


def _table(
    writer: IndicatorPdfReport, page: pymupdf.Page, data: pd.DataFrame,
    *, top: int, height: int, size: int,
) -> None:
    """Fit each cell without truncating labels or rounding projected numbers."""
    width = (PAGE_WIDTH - 2 * MARGIN) / len(data.columns)
    labels = pymupdf.TextWriter(page.rect)
    rows = [tuple(data.columns), *data.itertuples(index=False, name=None)]
    for index, row in enumerate(rows):
        y = top + height * index
        if index % 2 == 0:
            fill = (0.87, 0.92, 0.96) if index == 0 else (0.96, 0.97, 0.98)
            page.draw_rect((MARGIN, y, PAGE_WIDTH - MARGIN, y + height), color=None, fill=fill)
        for column, value in enumerate(row):
            if pd.isna(value) or value == '':
                continue
            text = str(value)
            length = writer.font.text_length(text, fontsize=1)
            font_size = min(size, (width - 6) / max(length, 1))
            x = MARGIN + column * width + (width - length * font_size) / 2
            labels.append((x, y + height / 2 + font_size * 0.35), text,
                          font=writer.font, fontsize=font_size)
    labels.write_text(page, color=INK)


def _summary(writer: IndicatorPdfReport, frame: pd.DataFrame, products: tuple[str, ...]) -> None:
    batches = frame.groupby(GROUP, sort=True)
    summary = batches.agg(
        产品状态=('产品状态', lambda values: '、'.join(sorted(values.dropna().unique()))),
        测试画面=('测试画面', lambda values: ' / '.join(ordered_screens(values.to_frame()))),
        最长测试时间=('测试时间', 'max'), 测点数=('测试时间', 'size'),
    ).reset_index()
    present = set(frame['产品型号'])
    empty = [product for product in products if product not in present]
    subtitle = f'批次概览    |    {frame["产品型号"].nunique()} 款产品    ·    {len(summary)} 组    ·    {len(frame)} 条记录'
    notes = [
        '样品按产品、蒸镀批次和画面分别编号。实线为实测，虚线为预测，菱形为规格点。JNCD 仅绘制 W 画面。',
        '后附全部画面的测试明细。缺测值留空，无有效测点的指标不绘图。',
    ]
    if empty:
        notes.append('所选范围内暂无记录的产品：' + '、'.join(empty))
    for offset in range(0, len(summary), SUMMARY_ROWS):
        page = writer.new_page(subtitle)
        _table(writer, page, summary.iloc[offset:offset + SUMMARY_ROWS], top=100, height=23, size=12)
        for index, note in enumerate(notes):
            page.insert_text((MARGIN, 728 + index * 22), note, fontname=FONT_NAME, fontsize=12, color=INK)


def build_lifetime_pdf(
    frame: pd.DataFrame, specs: dict[tuple[str, str], float], *,
    products: tuple[str, ...], generated: date, temp_root: Path,
) -> bytes:
    public = frame.loc[frame['产品型号'].isin(products), list(REPORT_FIELDS.values())]
    if public.empty:
        raise ReportExportError('所选范围暂无可导出的寿命测试记录。')
    with pymupdf.open() as document:
        writer = IndicatorPdfReport(document, report_name=TITLE, title=TITLE, period_label=f'生成日期：{generated}')
        _summary(writer, public, products)
        contents = [[1, '批次概览', 1]]
        first_chart = len(document) + 1
        plotted = append_chart_rows(writer, _chart_rows(public, specs), temp_root=temp_root)
        if plotted:
            contents.append([1, '寿命数据曲线图', first_chart])
        else:
            document[0].insert_text((MARGIN, 795), '暂无有效曲线。', fontname=FONT_NAME, fontsize=12, color=INK)
        contents.append([1, '寿命测试明细', len(document) + 1])
        indexed = set()
        for offset in range(0, len(public), DETAIL_ROWS):
            part = public.iloc[offset:offset + DETAIL_ROWS]
            page = writer.new_page(f'寿命测试明细    |    第 {offset + 1} - {offset + len(part)} 条，共 {len(public)} 条')
            for product, batch in part[GROUP].drop_duplicates().itertuples(index=False, name=None):
                if (product, batch) not in indexed:
                    contents.append([2, f'{product} · {batch}', page.number + 1])
                    indexed.add((product, batch))
            _table(writer, page, part, top=100, height=20, size=10)
        document.set_toc(contents)
        result = writer.to_bytes()
        if len(result) > MAX_REPORT_BYTES:
            raise ReportExportError('报告过大，请缩小筛选范围后重试。')
        return result
