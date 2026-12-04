"""The business workbook retains history and publishes the approved time slice."""
from datetime import date, datetime

import pandas as pd

from src.equipment_domain.infrastructure.parts_alert_workbook import PartsAlertWorkbook, PARTS_DECISIONS
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.utils.excel_tools import replace_workbook_sheets
from src.yield_domain.application.alert_results import YieldAlertResults
from src.yield_domain.infrastructure.alert_result_workbooks import YieldAlertWorkbookStore


def test_parts_use_inspection_date_and_retain_the_physical_parts_flag(tmp_path):
    path = tmp_path / "parts.xlsx"
    store = PartsAlertWorkbook(path)
    candidate = pd.DataFrame([{"厂别": "ARRAY", "设备类型": "CVD", "站点": "0001",
                               "机台号-腔室": "M1-A", "测量时间": "2026-11-20", "使用进度": 120}])
    assert len(store.save(candidate, as_of_date="2026-12-02", last_update="2026-11-20")) == 1
    main = pd.read_excel(path, sheet_name=PARTS_DECISIONS.sheet, dtype=object)
    assert replace_workbook_sheets(path, {PARTS_DECISIONS.sheet: main.assign(Flag="Delete")}).written
    assert store.save(candidate, as_of_date="2026-12-03", last_update="2026-11-20").empty
    sheets = pd.read_excel(path, sheet_name=None, dtype=object)
    assert set(sheets) == {PARTS_DECISIONS.sheet, "__meta__"}
    assert list(sheets[PARTS_DECISIONS.sheet]["Flag"]) == ["Delete", "Delete"]
    assert len(sheets[PARTS_DECISIONS.sheet]) == 2


def test_parts_new_keys_use_configured_flag_and_keep_previous_decisions(tmp_path, monkeypatch):
    monkeypatch.setattr(ConfigLoader, "get_project_root", lambda: tmp_path)
    config = tmp_path / "config" / "global.yaml"
    config.parent.mkdir()
    store = PartsAlertWorkbook(tmp_path / "parts.xlsx")
    candidate = pd.DataFrame([{"厂别": "ARRAY", "站点": "0001", "机台号-腔室": "M1-A", "使用进度": 120}])
    assert len(store.save(candidate, as_of_date="2026-12-02", last_update="2026-12-02")) == 1

    config.write_text("decoration:\n  default_flags:\n    parts: true\n", encoding="utf-8")
    observed = pd.concat([candidate, candidate.assign(**{"机台号-腔室": "M1-B"})], ignore_index=True)
    public = store.save(observed, as_of_date="2026-12-03", last_update="2026-12-03")
    assert public["机台号-腔室"].tolist() == ["M1-A"]
    saved = pd.read_excel(store.path, sheet_name=PARTS_DECISIONS.sheet, dtype=object)
    assert saved.groupby("机台号-腔室")["Flag"].agg(list).to_dict() == {"M1-A": [False, False], "M1-B": [True]}


def test_yield_trend_uses_last_completed_period_even_when_current_marker_differs(tmp_path, monkeypatch):
    from src.shared_kernel.config import ConfigLoader

    monkeypatch.setattr(ConfigLoader, "get_project_root", lambda: tmp_path)
    store = YieldAlertWorkbookStore({"lot": tmp_path / "lot.xlsx", "trend": tmp_path / "trend.xlsx"})
    now = datetime(2026, 12, 4, 10)
    results = YieldAlertResults(store, policy_signature=lambda _product: "policy",
                                ttl_seconds=86400, clock=lambda: now)
    base = dict(level="group", defect_group="group", defect_desc="", curr_rate=3,
                prev_rate=1, rules="jump", period_scope="weekly")
    previous = {**base, "time_period": "2026-W48", "is_current": False}
    current = {**base, "time_period": "2026-W49", "is_current": True}
    def publish(rows, signature):
        results.publish("P1", "trend", rows, reference_date=date(2026, 12, 4),
                        coverage_start="2026-11-01", coverage_end="2026-12-04", has_data=True,
                        health={"status": "fresh", "refreshed_at": now.isoformat()}, calculation_signature=signature)

    publish([previous, current], "first")
    selected = results.read("P1", "trend", date(2026, 12, 4))
    assert selected.records["time_period"].tolist() == ["2026-W48"]
    assert selected.release_records["flag"].tolist() == [False]

    config = tmp_path / "config" / "global.yaml"
    config.parent.mkdir()
    config.write_text("decoration:\n  default_flags:\n    yield_trend: true\n", encoding="utf-8")
    new = {**previous, "defect_group": "new"}
    publish([previous, current, new], "new-group")
    selected = results.read("P1", "trend", date(2026, 12, 4))
    assert selected.release_records["defect_group"].tolist() == ["group"]
    flags = store.read_product("P1", "trend")["records"].set_index("defect_group")["flag"]
    assert flags.loc["new"]

    publish([current], "rechecked")
    assert results.read("P1", "trend", date(2026, 12, 4)).records.empty
    saved = store.read_product("P1", "trend")
    assert set(saved["records"]["time_period"]) == {"2026-W48", "2026-W49"}
    assert set(store._sheets("trend")) == {"P1", "P1__meta"}
