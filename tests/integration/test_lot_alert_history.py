"""Read and write the same historical workbooks used by alert publication."""
from datetime import date, datetime

import pandas as pd

from src.indicator_domain.application.qtime.alert_results import QTimeAlertResults
from src.indicator_domain.core.qtime.decoration import DECISION_COLUMNS
from src.indicator_domain.infrastructure.qtime.alert_workbook import QTimeAlertWorkbook
from src.shared_kernel.utils import excel_tools
from src.yield_domain.application.alert_results import LOT_RELEASE_KEYS, RESULT_COLUMNS, YieldAlertResults
from src.yield_domain.infrastructure.alert_result_workbooks import YieldAlertWorkbookStore


HEALTH = {"status": "fresh", "refreshed_at": "2026-12-07T07:00:00+08:00"}


def test_yield_lot_history_keeps_flags_between_publications(tmp_path):
    path = tmp_path / "lot.xlsx"
    store = YieldAlertWorkbookStore({"lot": path, "trend": tmp_path / "trend.xlsx"})
    publisher = YieldAlertResults(store, policy_signature=lambda _product: "fixture", ttl_seconds=86400)
    base = dict.fromkeys(RESULT_COLUMNS["lot"], "1")
    base.update(dict(zip(LOT_RELEASE_KEYS, ("LOT-1", "OOS", "2026/11/25"))), factory="ARRAY")
    next_week = dict(base)
    next_week[LOT_RELEASE_KEYS[0]], next_week[LOT_RELEASE_KEYS[-1]] = "LOT-2", "2026/12/02"

    def publish(rows, start, end):
        publisher.publish("P1", "lot", rows, reference_date=date.fromisoformat(end),
                          coverage_start=start, coverage_end=end, has_data=True, health=HEALTH,
                          calculation_signature=end)

    publish([base], "2026-11-23", "2026-11-29")
    frame = pd.read_excel(path, sheet_name="P1", dtype=object)
    assert frame["flag"].tolist() == [True]
    assert excel_tools.replace_workbook_sheets(path, {"P1": frame.assign(flag=False)}).written
    publish([next_week], "2026-11-30", "2026-12-06")
    with pd.ExcelFile(path) as workbook:
        assert set(workbook.sheet_names) == {"P1"}
    history = store.read_product("P1", "lot")["records"]
    assert history.set_index(LOT_RELEASE_KEYS[0])["flag"].to_dict() == {"LOT-1": False, "LOT-2": True}
    old = publisher.read("P1", "lot", date(2026, 12, 7), start_date="2026-11-23",
                         end_date="2026-11-29", check_freshness=False)
    last_week = publisher.read("P1", "lot", date(2026, 12, 7), check_freshness=False)
    assert old.release_records[LOT_RELEASE_KEYS[0]].tolist() == ["LOT-1"]
    assert last_week.release_records.empty and last_week.release_evidence
    publish([base, next_week], "2026-11-23", "2026-12-07")
    assert store.read_product("P1", "lot")["records"].set_index(LOT_RELEASE_KEYS[0])["flag"].to_dict() == {
        "LOT-1": False, "LOT-2": True,
    }


def test_qtime_shop_history_keeps_flags_and_reads_previous_iso_week(tmp_path):
    path = tmp_path / "qtime_alerts.xlsx"
    store = QTimeAlertWorkbook(path)
    publisher = QTimeAlertResults(store, ttl_seconds=86400, clock=lambda: datetime(2026, 12, 7, 7))
    candidate = dict(shop="ARRAY", prodcode="P1", f_step="001", t_step="002", step_desc="route",
                     lot_id="LOT-1", timekey="20261125120000", q_spec=1.0, wait_time=2.0, over_hours=1.0,
                     flag=False)
    upcoming = {**candidate, "lot_id": "LOT-2", "timekey": "20261202120000"}

    def publish(row, day):
        candidates = pd.DataFrame([row])
        publisher.publish("ARRAY", candidates, candidates, HEALTH, day, candidates=candidates)

    publish(candidate, date(2026, 11, 29))
    assert store.load_decisions()["flag"].tolist() == [True]
    store.save_decisions(pd.DataFrame([candidate])[DECISION_COLUMNS])
    publish(upcoming, date(2026, 12, 7))
    assert store.load_decisions().set_index("lot_id")["flag"].to_dict() == {"LOT-1": False, "LOT-2": True}
    old = publisher.read("P1", date(2026, 12, 7), shops=("ARRAY",), start_date="2026-11-23",
                         end_date="2026-11-29", check_freshness=False)
    last_week = publisher.read("P1", date(2026, 12, 7), shops=("ARRAY",), check_freshness=False)
    assert old["release_records"]["lot_id"].tolist() == ["LOT-1"]
    assert last_week["release_records"].empty and last_week["release_evidence"]
    assert path.is_file() and not (tmp_path / "qtime_oos_decoration.xlsx").exists()


def test_qtime_recovers_a_legacy_history_key_without_resetting_its_flag(tmp_path):
    store = QTimeAlertWorkbook(tmp_path / "qtime.xlsx")
    publisher = QTimeAlertResults(store, ttl_seconds=86400, clock=lambda: datetime(2026, 12, 7, 7))
    known = dict(shop="ARRAY", prodcode="P1", f_step="001", t_step="002", step_desc="route",
                 lot_id="OLD", timekey="20261125120000", q_spec=1.0, wait_time=2.0, over_hours=1.0,
                 flag=False)
    recovered = {**known, "lot_id": "RECOVERED"}
    facts = pd.DataFrame([known])
    publisher.publish("ARRAY", facts, facts, HEALTH, date(2026, 12, 4))
    meta = store.read()["__meta__"].assign(decision_schema=2)
    assert excel_tools.replace_workbook_sheets(store.path, {"__meta__": meta}).written
    legacy = pd.DataFrame([known, recovered])[DECISION_COLUMNS]
    assert store.migrate_decisions(legacy)
    assert not store.migrate_decisions(legacy)
    unassigned = store.read()["alerts_unassigned"]
    assert unassigned["lot_id"].tolist() == ["RECOVERED"] and unassigned["wait_time"].isna().all()
    source = publisher.read("P1", date(2026, 12, 4), shops=("ARRAY",), check_freshness=False)
    assert source["release_records"]["lot_id"].tolist() == ["OLD"]
    returned = pd.DataFrame([{**recovered, "flag": True}])
    publisher.publish("ARRAY", returned, returned.iloc[:0], HEALTH, date(2026, 12, 7), candidates=returned)
    assert store.read()["alerts_unassigned"].empty
    assert store.load_decisions().set_index("lot_id")["flag"].to_dict() == {"OLD": False, "RECOVERED": False}
