"""TT alerts use raw Total measurements and keep Lot and Sheet separate."""
import pandas as pd
import pytest

from src.inline_domain.core.aoi_tt.aoi_tt_decoration import (
    apply_aoi_tt_decoration, build_aoi_tt_oos_detail,
)
from src.inline_domain.core.aoi_tt.alert_points import build_tt_alert_points, normalize_tt_identity
from src.inline_domain.core.shared.ooc_decoration import build_aoi_tt_ooc_detail


def measurements():
    return pd.DataFrame([
        dict(factory="ARRAY", prod_code="P", step_id="11620", tt_name="TT",
             sheet_id=sheet, lot_id=lot, start_time=pd.Timestamp("2026-10-26") + pd.Timedelta(hours=i),
             tt_qty=value)
        for i, (sheet, lot, value) in enumerate([
            ("A", "A", 11), ("B", "A", 0), ("C", "L2", 6), ("D", "L2", 2),
            ("E", "L3", 3), ("F", " ", 10), ("G", None, 7),
        ])
    ])


def limits():
    return pd.DataFrame([dict(step_id="11620", tt_name="TT", usl=5, ucl=3)])


def test_raw_means_release_only_the_matching_limit_and_keep_first_time():
    raw = measurements()
    oos = build_aoi_tt_oos_detail(raw, limits())
    ooc = build_aoi_tt_ooc_detail(raw, limits())
    lots = oos.loc[oos.chart_kind.eq("lot")]
    assert lots.point_id.tolist() == ["A"]
    assert lots.tt_qty.item() == 5.5
    assert lots.start_time.item() == raw.start_time.min()
    assert set(oos.loc[oos.chart_kind.eq("sheet"), "point_id"]) == {"A", "C", "F", "G"}
    assert ooc[["chart_kind", "point_id", "tt_qty"]].values.tolist() == [["lot", "L2", 4]]
    assert build_aoi_tt_ooc_detail(raw, limits().drop(columns="ucl")).empty
    assert set(build_aoi_tt_ooc_detail(raw, limits().drop(columns="usl")).query(
        "chart_kind == 'lot'").point_id) == {"A", "L2"}


def test_lot_denominator_is_distinct_and_never_pools_other_products_or_sizes():
    raw = measurements().iloc[:2]
    extra = raw.iloc[:1]
    points = build_tt_alert_points(pd.concat([
        raw, extra.assign(tt_qty=2), extra.assign(particle_size="S", tt_qty=99),
        extra.assign(prod_code="Q", tt_qty=1),
    ], ignore_index=True))
    assert points.query("chart_kind == 'lot'").set_index("prod_code").tt_qty.to_dict() == {"P": 6.5, "Q": 1}


@pytest.mark.parametrize("action", [False, True, "Delete"])
def test_lot_decisions_do_not_change_member_sheet_values(action):
    raw = measurements().iloc[:2]
    facts = build_aoi_tt_oos_detail(raw, limits())
    facts["flag"] = facts.chart_kind.map({"sheet": False, "lot": action})
    result = apply_aoi_tt_decoration(raw, limits(), facts)
    assert result.tt_qty.tolist() == [11, 0]


def test_partial_point_identity_is_not_read_as_a_legacy_sheet():
    with pytest.raises(ValueError, match="identity"):
        normalize_tt_identity(measurements().assign(chart_kind="lot"))
