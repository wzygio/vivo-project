from datetime import date

import pandas as pd
import pymupdf
import pytest

from app.charts import report_pdf
from app.charts.iqc_domain.lifetime_pdf import build_lifetime_pdf
from src.iqc_domain.core.lifetime.report import project_report
from tests.unit.test_iqc_lifetime import source_frame


def test_export_includes_every_public_row_and_only_white_jncd(tmp_path, monkeypatch):
    charts = []

    def render(*, fig, file, **kwargs):
        charts.extend(fig)
        for path in file:
            image = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 10, 10), False)
            image.clear_with(200)
            image.save(path)

    monkeypatch.setattr(report_pdf.pio, 'write_images', render)
    source = source_frame()
    frame = project_report(pd.concat([source, source.assign(date_key=None)]))
    frame['Flag'] = 'private-decision'
    frame['panel_id'] = 'private-panel'
    data = build_lifetime_pdf(frame, {('M678', 'W'): 100}, products=('M678', 'Z622'),
                              generated=date(2026, 12, 18), temp_root=tmp_path)
    assert len(charts) == 18
    assert [f.layout.title.text for f in charts].count('JNCD') == 2
    assert any(t.marker.symbol == 'diamond' for t in charts[0].data)
    with pymupdf.open(stream=data, filetype='pdf') as document:
        text = ''.join(page.get_text() for page in document)
        assert '寿命测试报表' in text and '2026-12-18' in text and 'Z622' in text
        assert '未填写批次' in text and '2026/3/10' in text
        assert '厂别' not in text and '报表期间' not in text
        assert 'private' not in text and 'Flag' not in text and 'panel_id' not in text
        assert text.count('8.027367') == len(frame)
        assert [item[1] for item in document.get_toc() if item[0] == 2] == [
            'M678 · 2026/3/10', 'M678 · 未填写批次',
        ]
        assert sum(len(page.get_image_info()) for page in document) == 18
    assert list(tmp_path.iterdir()) == []


def test_no_curves_still_exports_measurements(tmp_path):
    frame = project_report(source_frame().assign(bu='R', eff_decay=None, lumi_decay=None))
    data = build_lifetime_pdf(frame, {}, products=('M678',), generated=date.today(), temp_root=tmp_path)
    with pymupdf.open(stream=data, filetype='pdf') as document:
        text = ''.join(page.get_text() for page in document)
        assert '暂无有效曲线' in text and '8.027367' in text
        assert 'nan' not in text and not any(page.get_image_info() for page in document)
    with pytest.raises(report_pdf.ReportExportError, match='暂无'):
        build_lifetime_pdf(frame.iloc[:0], {}, products=('M678',), generated=date.today(), temp_root=tmp_path)
