"""History estimates, exact project sets and mixed-period rollups."""

import pandas as pd
import pytest

from src.alert_domain.core.capability.capability_projects import (
    EXACT, ESTIMATE, MINIMUM, encode_projects, project_rollup,
)
from src.alert_domain.core.capability.capability_trend import normalize_capability_history


def weekly(populations):
    rows = []
    for week, projects in populations.items():
        historical = isinstance(projects, int)
        total = projects if historical else len(projects)
        rows.append({"产品": "P", "周期类型": "周度", "时间标签": week,
                     "CPK总项目数": total, "达标项目数": total, "预警项目数": 0,
                     "Cpk≥1.33达标率": 1.0, "统计口径": None if historical else EXACT,
                     "周度参数": None if historical else encode_projects(projects)})
    return normalize_capability_history(pd.DataFrame(rows))


def alert(week, name, flag=False, status="预警"):
    return dict(prod_code="P", factory="ARRAY", step_id="1", param_name=name, flag=flag,
                period_type="week", period_label=week, status=status, cpk_corrected=1.0)


A, B, C = [("ARRAY", "1", name) for name in "ABC"]


def test_union_within_month_then_add_counts_across_months():
    rows = weekly({"2026-W38": [A, B], "2026-W39": [A, C],
                   "2026-W40": [C, ("OLED", "1", "A"), ("ARRAY", "2", "A")]})
    events = pd.DataFrame([alert("2026-W38", "A"), alert("2026-W39", "A"),
                           alert("2026-W39", "C", status="已修饰或达标"), alert("2026-W40", "C")])
    result, details = project_rollup(rows, events, metric="cpk", as_of="2026-10-05", public=True)
    result = result.set_index("时间标签")
    assert result.loc["2026-09", ["CPK总项目数", "预警项目数"]].tolist() == [3, 1]
    assert not result["周期类型"].eq("季度").any()
    assert result.loc["2026-10", "预警项目数"] == 1
    assert result.loc["2026", ["CPK总项目数", "预警项目数", "Cpk≥1.33达标率"]].tolist() == [6, 2, 4 / 6]
    assert result.loc["2026", "统计口径"] == "月度累加"
    assert result.drop("2026")["统计口径"].eq(EXACT).all()
    assert len(details) == 7 and details["周判定"].eq("预警").sum() == 3


def test_historical_max_floor_and_mixed_period_dedup_are_idempotent():
    rows = weekly({"2026-W31": 0, "2026-W32": 0, "2026-W36": 6, "2026-W37": 4,
                   "2026-W40": [A, B], "2026-W41": [B, C]})
    events = pd.DataFrame([alert("2026-W31", "A"), alert("2026-W32", "B"),
                           alert("2026-W36", "A"), alert("2026-W37", "A"), alert("2026-W40", "A")])
    args = dict(ledger=events, metric="cpk", as_of="2026-10-12")
    result, _ = project_rollup(rows, **args)
    pd.testing.assert_frame_equal(result, project_rollup(result, **args)[0])
    result = result.set_index("时间标签")
    assert result.loc["2026-08", ["CPK总项目数", "达标项目数", "统计口径"]].tolist() == [2, 0, MINIMUM]
    assert result.loc["2026-09", ["CPK总项目数", "预警项目数"]].tolist() == [6, 1]
    assert result.loc["2026-10", ["CPK总项目数", "统计口径"]].tolist() == [3, EXACT]
    assert result.loc["2026-09", "统计口径"] == ESTIMATE
    assert result.loc["2026", ["CPK总项目数", "预警项目数", "统计口径"]].tolist() == [11, 4, "月度累加（含估算）"]
    assert result.loc["2026", "Cpk≥1.33达标率"] == 7 / 11


def test_public_delete_only_removes_one_week_and_unknown_keys_fail():
    rows = weekly({"2026-W40": [A], "2026-W41": [A]})
    events = pd.DataFrame([alert("2026-W40", "A", "Delete"), alert("2026-W41", "A")])
    result, details = project_rollup(rows, events, metric="cpk", as_of="2026-10-12", public=True)
    assert details["周度"].tolist() == ["2026-W41"]
    assert result.loc[result["时间标签"].eq("2026-10"), "CPK总项目数"].item() == 1
    with pytest.raises(ValueError, match="outside monitored"):
        project_rollup(rows, pd.DataFrame([alert("2026-W40", "B")]), metric="cpk", as_of="2026-10-12")
    with pytest.raises(ValueError, match="Missing saved"):
        project_rollup(rows.drop(columns="周度参数"), events, metric="cpk", as_of="2026-10-12")
    with pytest.raises(ValueError, match="Excel cell limit"):
        encode_projects([("A", "1", "a" * 33000)])
