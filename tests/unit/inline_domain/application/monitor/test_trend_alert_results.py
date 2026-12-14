from datetime import date, datetime, timedelta

import pandas as pd
import pytest

from src.inline_domain.application.monitor.trend_alert_results import TrendAlertResults
from src.inline_domain.infrastructure.monitor.trend_alert_workbook import TrendAlertWorkbook
from src.inline_domain.core.shared.density_trend_alerts import EVALUATION_VALUE_COLUMNS


def evaluation(product='M678', alert=True):
    row = dict.fromkeys(EVALUATION_VALUE_COLUMNS, 1)
    row.update(prod_code=product, factory='ARRAY', step_id='100', rs_code='RS',
               target_date='2026-10-26', is_alert=alert, daily_alert=alert, daily_evaluable=True)
    return pd.DataFrame([row])


def test_publish_read_and_second_product_are_independent(tmp_path):
    now = datetime(2026, 10, 27, 10)
    store = TrendAlertWorkbook(tmp_path / 'trend.xlsx')
    service = TrendAlertResults(store, scope='aoi_rs', ttl_seconds=3600, policy='p1', clock=lambda: now)
    day = date(2026, 10, 27)
    assert service.read('M678', day)['state'] == 'error'
    service.publish('M678', day, evaluation())
    version = store.signature()
    service.publish('M678', day, evaluation())
    assert version == store.signature()
    service.publish('M626', day, evaluation('M626', False))
    assert service.read('M678', day)['state'] == 'alert'
    assert service.read('M626', day)['state'] == 'ok'
    assert service.read('M678', day)['evaluation']['rs_code'].tolist() == ['RS']
    assert service.read('M678', day + timedelta(days=1))['state'] == 'error'


def test_expiry_policy_and_empty_evaluation(tmp_path):
    now = datetime(2026, 10, 27, 10)
    store = TrendAlertWorkbook(tmp_path / 'trend.xlsx')
    day = date(2026, 10, 27)
    service = TrendAlertResults(store, scope='aoi_tt', ttl_seconds=3600, policy='p1', clock=lambda: now)
    service.publish('M678', day, pd.DataFrame())
    assert service.read('M678', day)['state'] == 'no_data'
    expired = TrendAlertResults(store, scope='aoi_tt', ttl_seconds=3600, policy='p1', clock=lambda: now + timedelta(hours=2))
    assert expired.read('M678', day)['state'] == 'error'
    changed = TrendAlertResults(store, scope='aoi_tt', ttl_seconds=3600, policy='p2', clock=lambda: now)
    assert changed.read('M678', day)['state'] == 'error'


def test_invalid_product_does_not_publish(tmp_path):
    store = TrendAlertWorkbook(tmp_path / 'trend.xlsx')
    service = TrendAlertResults(store, scope='aoi_rs', ttl_seconds=3600, policy='p1')
    with pytest.raises(ValueError, match='Invalid'):
        service.publish('M678', date(2026, 10, 27), evaluation('M626'))
    assert not store.path.exists()


@pytest.mark.parametrize("scope,code", [("aoi_rs", "rs_code"), ("aoi_tt", "tt_name")])
def test_only_triggered_keys_enter_daily_history(tmp_path, scope, code):
    from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets

    day = date(2026, 10, 27)
    store = TrendAlertWorkbook(tmp_path / "trend.xlsx")
    service = TrendAlertResults(store, scope=scope, ttl_seconds=3600, policy="v")
    triggered = evaluation().rename(columns={"rs_code": code}).assign(step_id="0100")
    normal = triggered.assign(step_id="0101", daily_alert=False, is_alert=False)
    service.publish("M678", day, pd.concat([triggered, normal], ignore_index=True))
    book = read_workbook_sheets(store.path, preserve_text=True)
    assert set(book) == {"M678", "__meta__"}
    original = book["M678"]
    assert original.step_id.tolist() == ["0100"]
    assert original.flag.tolist() == [False]
    assert replace_workbook_sheets(store.path, {"M678": original.assign(flag=True, note="manual")}).written
    assert service.read("M678", day)["state"] == "ok"
    service.publish("M678", day, triggered.assign(target_density=7, daily_alert=False, is_alert=False))
    saved = read_workbook_sheets(store.path, preserve_text=True)["M678"]
    assert saved[["flag", "note", "target_density", "is_alert"]].values.tolist() == [[True, "manual", 7, False]]
    service.publish("M678", day, triggered.assign(target_density=9))
    assert service.read("M678", day)["records"].empty
    tomorrow = day + timedelta(days=1)
    service.publish("M678", tomorrow, triggered.assign(target_date="2026-10-27"))
    history = read_workbook_sheets(store.path, preserve_text=True)["M678"]
    assert history.flag.tolist() == [True, False]
    assert history.target_density.tolist() == [9, 1]
    result = service.read("M678", tomorrow)
    assert result["records"].target_date.tolist() == ["2026-10-27"]
    assert not {"note", "flag"}.intersection(result["evaluation"])
    service.publish("M678", tomorrow, pd.DataFrame())
    assert service.read("M678", tomorrow)["state"] == "no_data"
    history = read_workbook_sheets(store.path, preserve_text=True)["M678"]
    assert history.is_alert.tolist() == [True, False]
    assert history.target_density.tolist() == [9, ""]


def test_migrate_snapshot_with_saved_decisions_without_inventing_prior_alerts(tmp_path):
    from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets

    path = tmp_path / "old.xlsx"
    raw = pd.concat([evaluation(), evaluation(alert=False).assign(step_id="2")], ignore_index=True)
    flags = raw[["prod_code", "factory", "step_id", "rs_code", "target_date"]].assign(flag="Delete")
    meta = pd.DataFrame([dict(product="M678", reference_date="2026-10-27", decision_schema=2,
                              generated_at="2026-10-27T08:00:00", row_count=2, status="success", policy="v")])
    assert replace_workbook_sheets(path, {"M678": raw.assign(flag=False), "M678__flags": pd.concat([
        flags, flags.assign(target_date="2026-10-25")]), "__meta__": meta}).written
    store = TrendAlertWorkbook(path)
    service = TrendAlertResults(store, scope="aoi_rs", ttl_seconds=3600, policy="v",
                                clock=lambda: datetime(2026, 10, 27, 8))
    assert service.read("M678", date(2026, 10, 27))["records"].empty
    assert store.migrate()
    assert not store.migrate()
    sheets = read_workbook_sheets(path, preserve_text=True)
    assert set(sheets) == {"M678", "__meta__"}
    assert sheets["M678"].flag.tolist() == ["Delete"]
    service.publish("M678", date(2026, 10, 28), evaluation().assign(target_date="2026-10-27"))
    assert read_workbook_sheets(path)["M678"].flag.tolist() == ["Delete", False]


def test_reject_wrong_day_and_duplicate_keys_before_write(tmp_path):
    store = TrendAlertWorkbook(tmp_path / "t.xlsx")
    service = TrendAlertResults(store, scope="aoi_rs", ttl_seconds=3600, policy="v")
    for invalid in [evaluation().assign(target_date="2026-10-25"), pd.concat([evaluation(), evaluation()])]:
        with pytest.raises(ValueError):
            service.publish("M678", date(2026, 10, 27), invalid)
    assert not store.path.exists()


def test_same_day_recovery_missing_and_new_hits_keep_own_flags(tmp_path, monkeypatch):
    from src.shared_kernel.config import ConfigLoader
    from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets

    store = TrendAlertWorkbook(tmp_path / "rs.xlsx")
    service = TrendAlertResults(store, scope="aoi_rs", ttl_seconds=3600, policy="v")
    day = date(2026, 10, 27)
    hits = pd.concat([evaluation().assign(step_id=step) for step in ("A", "B", "C")], ignore_index=True)
    service.publish("M678", day, hits)
    old = read_workbook_sheets(store.path)["M678"].assign(flag=["Delete", False, False])
    assert replace_workbook_sheets(store.path, {"M678": old}).written
    monkeypatch.setattr(ConfigLoader, "get_default_decoration_flag", lambda module: module == "aoi_rs_trend")
    result = pd.concat([evaluation(alert=False).assign(step_id="C"), evaluation().assign(step_id="D"),
                        evaluation().assign(step_id="A")], ignore_index=True)
    service.publish("M678", day, result)
    assert service.read("M678", day)["state"] == "ok"
    ledger = read_workbook_sheets(store.path)["M678"]
    assert ledger.step_id.tolist() == ["A", "B", "C", "D"]
    assert ledger.flag.tolist() == ["Delete", False, False, True]
    assert ledger.daily_evaluable.tolist() == [True, False, True, True]
    service.publish("M678", day, hits)
    assert service.read("M678", day)["records"].step_id.tolist() == ["B", "C"]


def test_blank_flag_not_released_and_invalid_upload_cannot_overwrite(tmp_path):
    from src.shared_kernel.core.decoration_revision import VERSION_SHEET, upload_revision
    from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets

    store = TrendAlertWorkbook(tmp_path / "rs.xlsx")
    service = TrendAlertResults(store, scope="aoi_rs", ttl_seconds=3600, policy="v")
    day = date(2026, 10, 27)
    service.publish("M678", day, evaluation())
    row = read_workbook_sheets(store.path)["M678"].assign(flag="")
    assert replace_workbook_sheets(store.path, {"M678": row}).written
    assert service.read("M678", day)["records"].empty
    version = upload_revision(store.download("M678")[VERSION_SHEET])
    before = store.signature()
    for invalid in [row.assign(step_id="new", flag=False), row.assign(flag="invalid"), row.drop(columns="flag")]:
        with pytest.raises(ValueError):
            store.update("M678", invalid, revision=version)
    assert before == store.signature()
    assert store.update("M678", row.assign(flag=False), revision=version)
    assert service.read("M678", day)["state"] == "alert"
