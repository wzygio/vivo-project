from datetime import date, datetime

import pandas as pd
import pytest

from src.indicator_domain.application.qtime.alert_results import QTimeAlertResults
from src.indicator_domain.application.qtime.service import QTimeReportService
from src.indicator_domain.infrastructure.qtime.alert_workbook import QTimeAlertWorkbook
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.data_health import attach_data_health
from src.shared_kernel.utils.excel_tools import replace_workbook_sheets

DAY = date(2026, 10, 27)
NOW = datetime(2026, 10, 27, 10)
HEALTH = {"status": "fresh", "refreshed_at": "2026-10-27T09:00:00"}


def source_rows():
    return pd.DataFrame([dict(prodcode="P1", f_step="001", t_step="002",
        step_desc="FROM_TO", lot_id="0001", q_spec=1., wait_time=2.,
        over_hours=1., timekey="20261020100000", flag=False)])


def test_publication_retains_explicit_release_evidence_without_public_flag(tmp_path):
    service = QTimeAlertResults(QTimeAlertWorkbook(tmp_path / "qtime.xlsx"),
        ttl_seconds=86400, clock=lambda: NOW)
    rows = source_rows()
    service.publish("ARRAY", rows, rows, HEALTH, DAY)
    assert service.store.load_decisions().flag.tolist() == [True]
    service.store.save_decisions(service.store.load_decisions().assign(flag=False))
    result = service.read("P1", DAY, shops=("ARRAY",))
    assert result["release_evidence"] is True
    assert result["release_records"]["flag"].tolist() == [False]
    assert "flag" not in result["alerts"]
    assert "flag" not in result["records"]


@pytest.mark.parametrize("flag", [True, "Delete", None, "invalid"])
def test_publication_rejects_unreleased_rows(tmp_path, flag):
    service = QTimeAlertResults(QTimeAlertWorkbook(tmp_path / "qtime.xlsx"),
        ttl_seconds=86400, clock=lambda: NOW)
    rows = source_rows().assign(flag=flag)
    with pytest.raises(ValueError, match="release"):
        service.publish("ARRAY", rows, rows, HEALTH, DAY)
    assert not service.store.path.exists()


def test_legacy_rows_remain_public_but_are_not_explicit_api_release_evidence(tmp_path):
    service = QTimeAlertResults(QTimeAlertWorkbook(tmp_path / "qtime.xlsx"),
        ttl_seconds=86400, clock=lambda: NOW)
    rows = source_rows()
    service.publish("ARRAY", rows, rows, HEALTH, DAY)
    path = service.store.path
    legacy = pd.read_excel(path, sheet_name="alerts_ARRAY").drop(columns="flag")
    meta = pd.read_excel(path, sheet_name="__meta__").drop(columns=["decision_schema", "coverage_windows"])
    assert replace_workbook_sheets(path, {"alerts_ARRAY": legacy, "__meta__": meta}).written
    before = path.read_bytes()
    result = service.read("P1", DAY, shops=("ARRAY",))
    assert result["state"] == "alert"
    assert result["release_evidence"] is False
    assert result["release_records"].empty
    assert path.read_bytes() == before


def test_qtime_revoke_is_read_only_and_normal_publish_keeps_the_stored_flag(tmp_path):
    service = QTimeAlertResults(QTimeAlertWorkbook(tmp_path / "qtime.xlsx"),
        ttl_seconds=86400, clock=lambda: NOW)
    rows = source_rows()
    service.publish("ARRAY", rows, rows, HEALTH, DAY, candidates=rows)
    path = service.store.path
    edited = pd.read_excel(path, sheet_name="alerts_ARRAY", dtype=object).assign(flag=True)
    assert replace_workbook_sheets(path, {"alerts_ARRAY": edited}).written
    before = path.read_bytes()
    revoked = service.read("P1", DAY, shops=("ARRAY",))
    assert revoked["state"] == "ok" and revoked["release_records"].empty
    assert path.read_bytes() == before
    service.publish("ARRAY", rows, rows, HEALTH, DAY, candidates=rows)
    restored = service.read("P1", DAY, shops=("ARRAY",))
    assert restored["release_records"].empty
    assert service.store.load_decisions()["flag"].tolist() == [True]


def test_qtime_missing_release_column_is_rejected_before_writing(tmp_path):
    service = QTimeAlertResults(QTimeAlertWorkbook(tmp_path / "qtime.xlsx"),
        ttl_seconds=86400, clock=lambda: NOW)
    rows = source_rows().drop(columns="flag")
    with pytest.raises(ValueError, match="release"):
        service.publish("ARRAY", rows, rows, HEALTH, DAY)
    assert not service.store.path.exists()


@pytest.mark.parametrize("legacy", [False, True])
def test_configured_qtime_flag_controls_new_candidates_in_both_workbook_layouts(tmp_path, monkeypatch, legacy):
    monkeypatch.setattr(ConfigLoader, "get_project_root", lambda: tmp_path)
    path = tmp_path / "config" / "global.yaml"
    path.parent.mkdir()
    path.write_text("decoration:\n  default_flags:\n    qtime_oos: false\n", encoding="utf-8")
    legacy_path = tmp_path / "legacy.xlsx" if legacy else None
    workbook = QTimeAlertWorkbook(tmp_path / "qtime.xlsx", legacy_decision_path=legacy_path)
    if legacy:
        source_rows().assign(flag=False).to_excel(legacy_path, sheet_name="决策台账", index=False)
    decisions = workbook
    results = QTimeAlertResults(workbook, ttl_seconds=86400, clock=lambda: NOW)
    service = QTimeReportService(None, decisions, constrain_display=True, alert_results=results)
    source = source_rows().assign(shop="ARRAY")
    monkeypatch.setattr(service, "get_current_report", lambda **_: attach_data_health(source.copy(), HEALTH))

    initial = service.get_current_monitoring(shop="ARRAY", step_descriptions=(), as_of=DAY)
    service.publish_alert_results(initial, "ARRAY", DAY)
    assert initial.details["wait_time"].tolist() == [2.0]
    assert initial.alerts["lot_id"].tolist() == ["0001"]
    assert decisions.load_decisions()["flag"].tolist() == [False]

    path.write_text("decoration:\n  default_flags:\n    qtime_oos: true\n", encoding="utf-8")
    source = pd.concat([source, source.assign(lot_id="0002")], ignore_index=True)
    updated = service.get_current_monitoring(shop="ARRAY", step_descriptions=(), as_of=DAY)
    service.publish_alert_results(updated, "ARRAY", DAY)
    assert updated.alerts["lot_id"].tolist() == ["0001"]
    assert updated.details.loc[updated.details["lot_id"].eq("0002"), "wait_time"].item() < 1.0
    assert decisions.load_decisions().set_index("lot_id")["flag"].to_dict() == {"0001": False, "0002": True}
