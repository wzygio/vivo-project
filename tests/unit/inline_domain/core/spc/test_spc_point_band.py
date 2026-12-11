from datetime import date
import hashlib

import pandas as pd
import pytest

from src.inline_domain.core.shared.sheet_oos_decoration import OOS_KEY_COLUMNS
from src.inline_domain.core.spc.spc_point_decoration import apply_spc_point_decoration
from src.inline_domain.application.shared.decorated_data import prepare_decorated_data
from src.inline_domain.core.spc.spc_calculator import build_period_capability_report


POLICY = (.5, "2026-10-05", "2026-10-07")


def points(values, times=None):
    return pd.DataFrame([
        dict(prod_code="P", factory="ARRAY", step_id="1", param_name="CD", sheet_id=f"S{i // 2}",
             site_name=f"P{i}", unit_id="EQ", param_value=value, data_type="SPC",
             sheet_start_time=pd.Timestamp(day))
        for i, (value, day) in enumerate(zip(values, times or ["2026-10-05"] * len(values)))
    ])


def specs(lsl=2., usl=10.):
    return pd.DataFrame([dict(prod_code="P", step_id="1", param_name="CD", lsl=lsl, usl=usl)])


def test_band_changes_all_outside_points_and_keeps_inside_points_and_source():
    source = points([1., 3., 4., 5., 8., 9., 11.])
    before = source.copy(deep=True)
    result = apply_spc_point_decoration(source, specs(), pd.DataFrame(), point_policy=POLICY)
    assert result.param_value.between(4., 8.).all()
    assert result.param_value.iloc[2:5].tolist() == [4., 5., 8.]
    assert result.usl.eq(10.).all() and result.lsl.eq(2.).all()
    assert len(result) == len(source)
    pd.testing.assert_frame_equal(source, before)
    shuffled = apply_spc_point_decoration(source.sample(frac=1, random_state=1), specs(), pd.DataFrame(), point_policy=POLICY)
    pd.testing.assert_series_equal(result.set_index("site_name").param_value.sort_index(), shuffled.set_index("site_name").param_value.sort_index())


def test_window_includes_end_day_and_outside_uses_legacy_clipping():
    source = points([11.] * 4, ["2026-10-04 23:59:59", "2026-10-05", "2026-10-07 23:59:59", "2026-10-08"])
    values = apply_spc_point_decoration(source, specs(), pd.DataFrame(), point_policy=POLICY).param_value
    assert values.iloc[[1, 2]].between(4., 8.).all()
    assert values.iloc[[0, 3]].between(8.8, 9.6).all()


def test_traditional_output_values_feed_the_special_margin_hash():
    source = points([1., 3., 5., 9., 11.])
    traditional = apply_spc_point_decoration(source, specs(), pd.DataFrame())
    assert traditional.param_value.iloc[0] != 1.
    assert traditional.param_value.iloc[-1] != 11.
    expected = []
    for row in traditional.itertuples(index=False):
        value = row.param_value
        if 4 <= value <= 8:
            expected.append(value)
            continue
        side = "upper" if value > 8 else "lower"
        seed = "|".join(str(part) for part in (
            row.prod_code, row.step_id, row.param_name, row.sheet_id,
            row.site_name, row.unit_id, value, side,
        ))
        h = int(hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12], 16) / 0xFFFFFFFFFFFF
        margin = (0.05 + h * 0.1) * 4
        expected.append(8 - margin if side == "upper" else 4 + margin)
    actual = apply_spc_point_decoration(source, specs(), pd.DataFrame(), point_policy=POLICY)
    assert actual.param_value.tolist() == pytest.approx(expected)


@pytest.mark.parametrize("flag", [False, "Delete"])
def test_manual_preservation_has_priority_over_band(flag):
    source = points([3., 11.])
    decisions = source[OOS_KEY_COLUMNS].drop_duplicates().assign(flag=flag)
    result = apply_spc_point_decoration(source, specs(), decisions, point_policy=POLICY)
    assert result.param_value.tolist() == ([] if flag == "Delete" else [3., 11.])


@pytest.mark.parametrize("policy", [None, POLICY])
def test_spc_exempt_parameter_bypasses_both_point_passes_and_honors_delete(policy):
    source = points([11., 9., 12., 13., 11.])
    source.loc[:3, "param_name"] = "pPa_X"
    limits = pd.concat([specs(), specs().assign(param_name="pPa_X")], ignore_index=True)
    decisions = source.iloc[[0, 2]][OOS_KEY_COLUMNS].assign(flag=[True, "Delete"])
    result = apply_spc_point_decoration(
        source, limits, decisions, point_policy=policy, exempt_param_name_contains=("PPA",),
    )
    assert result.site_name.tolist() == ["P0", "P1", "P4"]
    assert result.param_value.iloc[:2].tolist() == [11., 9.]
    assert result.param_value.iloc[2] < 10.


@pytest.mark.parametrize("lower,upper", [(None, None), (10., 2.), (2., 2.), (2., float("inf"))])
def test_invalid_double_sided_spec_does_not_change_values(lower, upper):
    source = points([3., 11.])
    result = apply_spc_point_decoration(source, specs(lower, upper), pd.DataFrame(), point_policy=POLICY)
    assert result.param_value.tolist() == [3., 11.]


@pytest.mark.parametrize("missing", ["usl", "lsl"])
def test_missing_spec_column_uses_remaining_limit_in_both_stages(missing):
    source = points([1., 11.])
    result = apply_spc_point_decoration(source, specs().drop(columns=missing), pd.DataFrame(), point_policy=POLICY)
    if missing == "usl":
        assert 2.55 <= result.param_value.iloc[0] <= 2.65
        assert result.param_value.iloc[1] == 11.
    else:
        assert result.param_value.iloc[0] == 1.
        assert 6.75 <= result.param_value.iloc[1] <= 7.25
    assert missing not in result.columns


def test_full_width_special_band_keeps_traditional_output():
    source = points([1., 3., 11.])
    traditional = apply_spc_point_decoration(source, specs(), pd.DataFrame())
    actual = apply_spc_point_decoration(source, specs(), pd.DataFrame(), point_policy=(1., *POLICY[1:]))
    pd.testing.assert_frame_equal(actual, traditional)


def test_features_and_capability_use_the_same_decorated_points(tmp_path):
    class Decisions:
        def load_sheet_oos_decisions(self, *_a):
            return pd.DataFrame()

    result = prepare_decorated_data(
        points([3., 9., 5., 11.]), specs(), "P", "spc", product_dir=tmp_path,
        persist=False, decoration_port=Decisions(), spc_point_policy=POLICY,
    )
    data = result.raw_measurements_df
    expected_means = data.groupby("sheet_id").param_value.mean()
    pd.testing.assert_series_equal(result.sheet_features_df.set_index("sheet_id").sheet_mean.sort_index(), expected_means.sort_index(), check_names=False)
    capability = build_period_capability_report(
        result.sheet_features_df, date(2026, 10, 12), data, "point_value", previous_week_only=True,
    ).iloc[0]
    mean, sigma = expected_means.mean(), data.param_value.std(ddof=1)
    assert capability["point_count"] == 4
    assert capability["cpk"] == pytest.approx(min(10. - mean, mean - 2.) / (3. * sigma))
    assert capability["cpm"] == pytest.approx((8. / (6. * sigma)) / (1. + abs(2. * (mean - 6.) / 8.)))
