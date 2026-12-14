from datetime import date, datetime
from io import BytesIO
from types import SimpleNamespace
from zipfile import ZipFile

import pandas as pd
import pytest

from app.sections.inline_domain.spc import point_download
from app.sections.inline_domain.spc.spc_console import default_point_window
from tools.spc_point_export import workbook
from tools.spc_point_export.__main__ import main


@pytest.mark.parametrize(("today", "previous_tuesday"), [
    ("2026-12-14", "2026-12-08"), ("2026-12-15", "2026-12-08"),
    ("2026-12-20", "2026-12-08"), ("2027-01-01", "2026-12-22"),
])
def test_default_window_uses_previous_calendar_week(today, previous_tuesday):
    assert default_point_window(date.fromisoformat(today)) == (
        datetime.fromisoformat(previous_tuesday + "T12:00"), datetime.fromisoformat(today + "T12:00"),
    )


def test_archive_contains_only_selected_workbooks_and_splits(monkeypatch, tmp_path):
    from src.shared_kernel.config import ConfigLoader
    from src.shared_kernel.report_cutoff import ReportCutoffPolicy
    from src.shared_kernel.data_forward import DataForwardPolicy

    monkeypatch.setattr(ConfigLoader, "get_enabled_products", lambda: ["P1", "P2", "P3"])
    monkeypatch.setattr(ConfigLoader, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(ConfigLoader, "get_report_cutoff_policy", ReportCutoffPolicy)
    monkeypatch.setattr(ConfigLoader, "get_data_forward_policy", lambda: DataForwardPolicy(enabled=True, offset_days=4))
    monkeypatch.setattr(workbook, "MAX_FILE_ROWS", 1)
    start, end = default_point_window(date(2026, 12, 14))
    seen = []

    def load(product, *_):
        seen.append(product)
        return pd.DataFrame({
            "prod_code": [product] * 3,
            "sheet_start_time": [start, end, end + pd.Timedelta(seconds=1)],
            "param_value": [1, 2, 3],
        }).head(0 if product == "P2" else 3)

    def run(command, **kwargs):
        assert command[1:5] == ["-X", "utf8", "-m", "tools.spc_point_export"]
        code = main(command[5:], loader=load, today=date(2026, 12, 13))
        return SimpleNamespace(returncode=code)

    monkeypatch.setattr(point_download.subprocess, "run", run)
    archive = point_download.build_point_archive(("P1", "P2"), start, end)
    assert seen == ["P1", "P2"]
    with ZipFile(BytesIO(archive)) as bundle:
        assert bundle.testzip() is None
        assert bundle.namelist() == [
            "SPC_P1_2026-12-08_2026-12-14_part01.xlsx",
            "SPC_P1_2026-12-08_2026-12-14_part02.xlsx",
            "SPC_P2_2026-12-08_2026-12-14.xlsx",
        ]
    assert not list(tmp_path.rglob("console-*"))


def test_failed_export_does_not_publish_partial_result(monkeypatch, tmp_path):
    monkeypatch.setattr(point_download.ConfigLoader, "get_enabled_products", lambda: ["P1"])
    monkeypatch.setattr(point_download.ConfigLoader, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(point_download.subprocess, "run", lambda *a, **kw: SimpleNamespace(returncode=2))
    with pytest.raises(point_download.ReportExportError, match="生成失败"):
        point_download.build_point_archive(("P1",), *default_point_window(date(2026, 12, 14)))
    assert not list(tmp_path.rglob("console-*"))


def test_failure_identifies_unfinished_product_without_internal_diagnostics(tmp_path):
    (tmp_path / "manifest.json").write_text(
        '{"status":"error","rows":[{"product":"P1"}],"error":"private diagnostic"}',
        encoding="utf-8",
    )
    error = point_download._export_failure(tmp_path, ("P1", "P2"), 2)
    assert "P2" in str(error) and "private diagnostic" not in str(error)
