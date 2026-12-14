"""TT release decisions across the Sheet-only to mixed-ledger upgrade."""
from datetime import date

import pandas as pd
import pytest

from src.inline_domain.application.monitor.excel_alarm_reader import ExcelAlarmReader
from src.inline_domain.application.monitor.limit_alert_query import LimitAlertQuery
from src.inline_domain.application.monitor.published_alert_rows import read_published_rows
from src.inline_domain.core.aoi_tt.aoi_tt_decoration import build_aoi_tt_oos_detail
from src.inline_domain.core.aoi_tt.alert_points import TT_POINT_KEYS, TT_SHEET_KEYS
from src.inline_domain.core.monitor.weekly_replacement import _count
from src.inline_domain.core.shared.ooc_decoration import build_aoi_tt_ooc_detail
from src.inline_domain.infrastructure.monitor.excel_alarm_store import ExcelAlarmStore
from src.inline_domain.infrastructure.monitor.published_alert_rows import release_controls
from src.inline_domain.infrastructure.shared.alert_decisions import AlertDecisionWorkbook
from src.inline_domain.infrastructure.shared.alert_ledger_repository import persist_alert_ledger_outcome
from src.shared_kernel.core.decoration_revision import VERSION_SHEET, upload_revision


@pytest.mark.parametrize("event,qty,builder", [
    ("OOS", 9, build_aoi_tt_oos_detail), ("OOC", 4, build_aoi_tt_ooc_detail),
])
def test_legacy_sheet_release_and_same_id_lot_are_independent(tmp_path, event, qty, builder):
    path = tmp_path / f"aoi_tt_{event.lower()}_decoration.xlsx"
    ref = date(2026, 11, 2)
    raw = pd.DataFrame([dict(factory="ARRAY", prod_code="P", step_id="11620", tt_name="TT",
                             sheet_id="001", lot_id="001", tt_qty=qty, start_time=pd.Timestamp("2026-10-28"))])
    specs = pd.DataFrame([dict(step_id="11620", tt_name="TT", ucl=3, usl=5)])
    facts = builder(raw, specs)
    old = facts.query("chart_kind == 'sheet'").drop(columns=["chart_kind", "point_id"]).assign(flag=True)
    with pd.ExcelWriter(path) as writer:
        old.to_excel(writer, sheet_name="P", index=False)
        old[TT_SHEET_KEYS].assign(flag=False).to_excel(writer, sheet_name="P__flags", index=False)

    def load(path, *_):
        return pd.read_excel(path, sheet_name=None, dtype=object)

    reader = ExcelAlarmReader(ExcelAlarmStore({"aoi_tt": path}, workbook_reader=load), event, strict_empty=True)
    query = LimitAlertQuery(reader)
    assert query.read("aoi_tt", "P", ref)["alerts"]["图类型"].tolist() == ["By Sheet"]
    keys, controls = release_controls(load(path), "P", "aoi_tt", event)
    legacy = read_published_rows(old, keys, controls, scope="aoi_tt", product="P", event=event, reference=ref)
    assert legacy.point_id.tolist() == ["001"]

    def refresh():
        return persist_alert_ledger_outcome(
            tmp_path, facts, path.name, "P", key_columns=TT_POINT_KEYS, scope="aoi_tt",
            prod_code="P", alarm_type=event, default_flag=True,
        ).decoration_df

    assert refresh().set_index("chart_kind").flag.to_dict() == {"sheet": False, "lot": True}
    admin = AlertDecisionWorkbook(path, TT_POINT_KEYS, default=True)
    download = admin.download("P")
    edits = download["决策台账"]
    edits["flag"] = edits.chart_kind.map({"sheet": "Delete", "lot": False})
    assert admin.update("P", edits, revision=upload_revision(download[VERSION_SHEET]))
    assert refresh().set_index("chart_kind").flag.to_dict() == {"sheet": "Delete", "lot": False}
    alerts = query.read("aoi_tt", "P", ref)["alerts"]
    assert alerts[["图类型", "点位ID", "TT数量/片"]].values.tolist() == [["By Lot", "001", qty]]
    projected = reader.read_product("aoi_tt", "P").alerts_df
    assert projected.item_id.tolist() == ["001"]
    assert _count(projected, "Total", pd.Timestamp("2026-10-26"), pd.Timestamp(ref)) == 0
    keys, controls = release_controls(load(path), "P", "aoi_tt", event)
    released = read_published_rows(facts, keys, controls, scope="aoi_tt", product="P", event=event, reference=ref)
    assert released.chart_kind.tolist() == ["lot"]


def test_tt_cache_signature_distinguishes_same_id_lot_and_sheet(tmp_path):
    from src.inline_domain.application.shared.decision_signature import get_scope_decision_signature

    path = tmp_path / "aoi_tt_oos_decoration.xlsx"
    base = dict(prod_code="P", step_id="11620", tt_name="TT", point_id="001")
    rows = pd.DataFrame([{**base, "chart_kind": "lot", "flag": False},
                         {**base, "chart_kind": "sheet", "flag": True}])
    rows.to_excel(path, sheet_name="P__flags", index=False)
    original = get_scope_decision_signature("aoi_tt", "P", tmp_path)
    rows.iloc[::-1].to_excel(path, sheet_name="P__flags", index=False)
    assert get_scope_decision_signature("aoi_tt", "P", tmp_path) == original
    rows["flag"] = ~rows["flag"]
    rows.to_excel(path, sheet_name="P__flags", index=False)
    assert get_scope_decision_signature("aoi_tt", "P", tmp_path) != original
