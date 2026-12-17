import pandas as pd
import pytest

from src.yield_domain.application.alert_service import AlertService


def test_alert_service_consumes_pre_filtered_data_without_app_config(tmp_path) -> None:
    alerts = AlertService.get_dashboard_alerts(
        mwd_group_data={},
        mwd_code_data={},
        product_dir=tmp_path,
    )

    assert alerts == []


def test_alert_service_disables_monthly_but_keeps_iso_week_comparisons(tmp_path) -> None:
    group_monthly = pd.DataFrame(
        {
            "defect_group": ["MonthlyGroup", "MonthlyGroup"],
            "time_period": ["2026-08", "2026-09"],
            "defect_rate": [0.001, 0.004],
        }
    )
    group_weekly = pd.DataFrame(
        {
            "defect_group": ["WeeklyGroup", "WeeklyGroup"],
            "time_period": ["2026-W36", "2026-W37"],
            "total_panels": [2000, 2000],
            "defect_rate": [0.010, 0.013],
        }
    )

    alerts = AlertService.get_dashboard_alerts(
        mwd_group_data={"monthly": group_monthly, "weekly": group_weekly},
        mwd_code_data={},
        product_dir=tmp_path,
    )

    assert len(alerts) == 1
    weekly_alert = alerts[0]
    assert "2026-W37" in weekly_alert
    assert "上周 1.00%" in weekly_alert
    assert "上月" not in weekly_alert


def test_alert_service_returns_structured_records_with_period_scope(tmp_path) -> None:
    code_monthly = pd.DataFrame(
        {
            "defect_desc": ["Particle"] * 3,
            "defect_group": ["DEFECT"] * 3,
            "time_period": ["2026-06", "2026-07", "2026-08"],
            "defect_rate": [0.001, 0.001, 0.005],
        }
    )
    code_weekly = pd.DataFrame(
        {
            "defect_desc": ["Scratch"] * 3,
            "defect_group": ["DEFECT"] * 3,
            "time_period": ["2026-W32", "2026-W33", "2026-W34"],
            "total_panels": [1, 1900, 1900],
            "defect_rate": [0.010, 0.010, 0.015],
        }
    )

    records = AlertService.get_dashboard_alert_records(
        mwd_group_data={},
        mwd_code_data={"monthly": code_monthly, "weekly": code_weekly},
    )

    assert len(records) == 1
    by_scope = {rec["period_scope"]: rec for rec in records}
    assert "monthly" not in by_scope
    assert by_scope["weekly"]["defect_desc"] == "Scratch"
    assert by_scope["weekly"]["time_period"] == "2026-W34"


def test_alert_service_records_empty_when_no_abnormality() -> None:
    assert AlertService.get_dashboard_alert_records(mwd_group_data={}, mwd_code_data={}) == []


def test_weekly_trend_keeps_iso_year_boundary() -> None:
    weekly = pd.DataFrame({'defect_group': ['G', 'G'],
                           'time_period': ['2026-W53', '2027-W01'],
                           'total_panels': [1900, 1900],
                           'defect_rate': [.001, .004]})
    records = AlertService.get_dashboard_alert_records({'weekly': weekly}, {})
    assert len(records) == 1
    assert records[0]['time_period'] == '2027-W01'
    assert records[0]['period_scope'] == 'weekly'


@pytest.mark.parametrize("previous,current,expected", [
    (1899, 5000, 0), (5000, 1899, 0), (0, 0, 0), (1900, 1900, 2),
    (None, 2000, 0), (2000, float("nan"), 0),
])
def test_weekly_volume_gate_applies_to_both_levels_and_all_outputs(tmp_path, previous, current, expected):
    frame = pd.DataFrame({
        "time_period": ["2026-W48", "2026-W49"],
        "defect_group": ["G", "G"], "defect_rate": [.001, .01],
        "total_panels": [previous, current],
    })
    group = {"weekly": frame}
    code = {"weekly": frame.assign(defect_desc="D")}
    assert len(AlertService.get_dashboard_alerts(group, code, tmp_path)) == expected
    assert len(AlertService.get_dashboard_alert_records(group, code)) == expected
    assert len(AlertService.get_dashboard_alert_history(group, code)) == expected


def test_skip_both_pairs_touching_a_small_week_without_changing_later_baselines():
    full = pd.DataFrame({
        "time_period": ["2026-W46", "2026-W47", "2026-W48", "2026-W49"],
        "defect_group": ["G"] * 4, "defect_rate": [.001, .01, .03, .08],
        "total_panels": [2000, 100, 1900, 2000],
    })
    history = AlertService.get_dashboard_alert_history({"weekly": full.tail(3), "weekly_full": full}, {})
    assert [(row["time_period"], row["prev_rate"]) for row in history] == [("2026-W49", .03)]
    assert not AlertService.get_dashboard_alert_records({"weekly": full.iloc[[0, 2]]}, {})
    assert not AlertService.get_dashboard_alert_records({"weekly": full.drop(columns="total_panels")}, {})
