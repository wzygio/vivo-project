"""Excel edits must reach both the AOI report and the saved alert reader."""

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from src.inline_domain.application.monitor.excel_alarm_reader import ExcelAlarmReader
from src.inline_domain.application.monitor.limit_alert_query import LimitAlertQuery
from src.inline_domain.application.shared.decision_signature import get_scope_decision_signature
from src.inline_domain.core.shared.alert_ledger_names import OOS_WORKBOOK_NAMES
from src.inline_domain.infrastructure.monitor.excel_alarm_store import ExcelAlarmStore
from src.inline_domain.infrastructure.shared.alert_decision_repository import AlertDecisionWorkbookRepository
from src.inline_domain.infrastructure.shared.alert_decisions import AlertDecisionWorkbook
from src.inline_domain.infrastructure.shared.alert_ledger_repository import (
    load_refresh_meta,
    persist_alert_ledger_outcome,
)
from src.inline_domain.infrastructure.shared.oos_history_store import OosHistoryStore
from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets


PRODUCT = "Z517"
SHEET = "L3Z66B01221"
LOT = "L3Z66B012AA"
DAY = date(2026, 12, 15)


def _facts(scope: str) -> pd.DataFrame:
    event = pd.Timestamp("2026-12-13 13:02:45")
    points = pd.DataFrame({"chart_kind": ["lot", "sheet"], "point_id": [LOT, SHEET]})
    points = points.assign(prod_code=PRODUCT, factory="ARRAY")
    if scope == "aoi_rs":
        return points.assign(step_id="15629", rs_code="A5DMR", sheet_start_time=event,
                             value=[254 / 30, 240.0], spec=[7.0, 20.0])
    return points.assign(step_id="15620", tt_name="TDSUM", start_time=event,
                         tt_qty=[1200.0, 5000.0], usl=1100.0, sheet_id=["", SHEET], lot_id=LOT)


@pytest.mark.parametrize("scope", ["aoi_rs", "aoi_tt"])
def test_detail_edits_survive_refresh_and_history(tmp_path: Path, scope: str) -> None:
    path = tmp_path / OOS_WORKBOOK_NAMES[scope]
    keys = OosHistoryStore.contract_for(scope).key_columns
    facts = _facts(scope)
    reader = LimitAlertQuery(ExcelAlarmReader(ExcelAlarmStore({scope: path})))

    def signature() -> str:
        return get_scope_decision_signature(scope, PRODUCT, tmp_path)

    def refresh(data: pd.DataFrame, revision: str) -> pd.DataFrame:
        return persist_alert_ledger_outcome(
            tmp_path, data, path.name, PRODUCT, keys, scope=scope,
            parameter_column="rs_code" if scope == "aoi_rs" else "tt_name",
            product_revision=revision, decision_signature=signature(),
        ).decoration_df

    refresh(facts, "initial")
    before = signature()
    assert reader.read(scope, PRODUCT, DAY)["state"] == "ok"
    detail = read_workbook_sheets(path, preserve_text=True)[PRODUCT]
    assert replace_workbook_sheets(path, {PRODUCT: detail.iloc[::-1].assign(flag=False)}).written
    edited = signature()
    assert edited != before
    assert set(reader.read(scope, PRODUCT, DAY)["alerts"]["点位ID"]) == {SHEET, LOT}
    history = AlertDecisionWorkbookRepository(tmp_path)
    assert history.load_decisions(path.name, PRODUCT, keys).flag.tolist() == [False, False]
    assert refresh(facts, "refresh").flag.tolist() == [False, False]
    assert signature() == edited
    assert list(read_workbook_sheets(path)) == [PRODUCT]
    assert reader.read(scope, PRODUCT, date(2026, 12, 22))["state"] == "ok"
    refresh(facts.iloc[:0], "empty")
    assert reader.read(scope, PRODUCT, DAY)["state"] == "ok"
    assert read_workbook_sheets(path)[PRODUCT].flag.tolist() == [False, False]
    assert refresh(facts, "return").flag.tolist() == [False, False]

    detail = read_workbook_sheets(path, preserve_text=True)[PRODUCT]
    assert replace_workbook_sheets(path, {PRODUCT: detail.assign(flag=["Delete", True])}).written
    # Excel row order was reversed above. Decisions follow the point ID.
    assert refresh(facts, "manual").set_index("point_id").flag.to_dict() == {
        SHEET: "Delete", LOT: True,
    }
    assert reader.read(scope, PRODUCT, DAY)["state"] == "ok"


def test_rs_signature_distinguishes_which_point_is_released(tmp_path: Path) -> None:
    path = tmp_path / OOS_WORKBOOK_NAMES["aoi_rs"]
    flags = _facts("aoi_rs").assign(flag=[False, True])
    assert replace_workbook_sheets(path, {PRODUCT: flags}).written
    before = get_scope_decision_signature("aoi_rs", PRODUCT, tmp_path)
    swapped = flags.assign(flag=[True, False]).iloc[::-1]
    assert replace_workbook_sheets(path, {PRODUCT: swapped}).written
    assert get_scope_decision_signature("aoi_rs", PRODUCT, tmp_path) != before


@pytest.mark.parametrize("scope", ["aoi_rs", "aoi_tt"])
def test_detail_wins_over_retired_sheet_and_retains_notes(tmp_path: Path, scope: str) -> None:
    path = tmp_path / "custom.xlsx"
    keys = list(OosHistoryStore.contract_for(scope).key_columns)
    facts = _facts(scope)
    args = (tmp_path, facts, path.name, PRODUCT, keys)
    detail = facts.assign(flag=[False, "Delete"], note=["L", "S"])
    obsolete = facts[keys].assign(flag=True, synced_flag=True)
    assert replace_workbook_sheets(path, {PRODUCT: detail, PRODUCT + "__flags": obsolete}).written
    admin = AlertDecisionWorkbook(path, keys, default=True)
    assert admin.download(PRODUCT)["决策台账"].flag.tolist() == [False, "Delete"]
    reader = LimitAlertQuery(ExcelAlarmReader(ExcelAlarmStore({scope: path})))
    assert reader.read(scope, PRODUCT, DAY)["records"].point_id.tolist() == [LOT]
    result = persist_alert_ledger_outcome(*args, scope=scope, product_revision="refresh")
    assert result.decoration_df.flag.tolist() == [False, "Delete"]
    assert list(read_workbook_sheets(path)) == [PRODUCT]
    assert read_workbook_sheets(path)[PRODUCT].note.tolist() == ["L", "S"]


def test_new_keys_only_get_default_once(tmp_path: Path) -> None:
    scope = "aoi_rs"
    path = tmp_path / "custom.xlsx"
    keys = list(OosHistoryStore.contract_for(scope).key_columns)
    facts = _facts(scope)
    assert replace_workbook_sheets(path, {PRODUCT: facts.iloc[:1].assign(flag=False)}).written
    args = (tmp_path, facts, path.name, PRODUCT, keys)
    result = persist_alert_ledger_outcome(*args, scope=scope)
    assert result.decoration_df.flag.tolist() == [False, True]
    changed = facts.assign(value=[9.0, 250.0])
    result = persist_alert_ledger_outcome(tmp_path, changed, path.name, PRODUCT, keys,
                                          scope=scope, default_flag=False)
    assert result.decoration_df.flag.tolist() == [False, True]
    assert read_workbook_sheets(path)[PRODUCT].value.tolist() == [9, 250]


def test_admin_update_edits_detail_only(tmp_path: Path) -> None:
    scope = "aoi_rs"
    path = tmp_path / "custom.xlsx"
    keys = list(OosHistoryStore.contract_for(scope).key_columns)
    facts = _facts(scope)
    args = (tmp_path, facts, path.name, PRODUCT, keys)
    persist_alert_ledger_outcome(*args, scope=scope)
    admin = AlertDecisionWorkbook(path, keys, default=True)
    payload = admin.download(PRODUCT)
    assert "当前明细" not in payload
    changes = payload["决策台账"].iloc[:1].assign(flag=False, value=-1)
    before = load_refresh_meta(tmp_path, path.name, scope, PRODUCT)
    assert before is not None
    assert admin.update(PRODUCT, changes)
    assert load_refresh_meta(tmp_path, path.name, scope, PRODUCT) == before
    detail = read_workbook_sheets(path, preserve_text=True)[PRODUCT]
    assert detail.flag.tolist() == [False, True]
    assert detail.value.tolist() == pytest.approx(facts.value.tolist())
    assert replace_workbook_sheets(path, {PRODUCT: detail.assign(flag=[True, "Delete"])}).written
    assert persist_alert_ledger_outcome(*args, scope=scope).decoration_df.flag.tolist() == [True, "Delete"]


def test_migration_keeps_other_products_inspection_metadata(tmp_path: Path) -> None:
    scope = "aoi_rs"
    path = tmp_path / "custom.xlsx"
    keys = OosHistoryStore.contract_for(scope).key_columns
    facts = _facts(scope)
    other = facts.assign(prod_code="Z553", flag=False)
    legacy = pd.DataFrame([{
        "scope": scope, "prod_code": "Z553", "product_revision": "prev",
        "last_generated_at": "2026-12-15 09:00:00",
    }])
    assert replace_workbook_sheets(path, {"Z553": other, "__refresh_meta__": legacy}).written
    persist_alert_ledger_outcome(tmp_path, facts, path.name, PRODUCT, keys)
    assert set(read_workbook_sheets(path)) == {"Z553", PRODUCT}
    assert load_refresh_meta(tmp_path, path.name, scope, "Z553")["product_revision"] == "prev"
    assert load_refresh_meta(tmp_path, path.name, scope, PRODUCT) is None
