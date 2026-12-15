from __future__ import annotations

from dataclasses import replace
import os

import pandas as pd
import pytest

from src.equipment_domain.config import get_equipment_runtime_config
from src.equipment_domain.infrastructure import data_loader
from src.equipment_domain.infrastructure.fake_data import (
    FabricationPolicy,
    build_fabricated_snapshot_path,
    generate_fabricated_snapshot,
    write_fabricated_snapshot,
)
from src.equipment_domain.infrastructure.fake_data_updater import (
    ensure_fabricated_snapshot_file,
    update_fabricated_snapshot,
    update_fabricated_snapshot_file,
)


def _policy() -> FabricationPolicy:
    return FabricationPolicy(
        random_seed=20260715,
        initial_value_ratio_range=(0.0, 1.0),
        initial_lookback_days=2,
        update_increment_ratio=0.15,
        reset_ratio_range=(0.0, 0.30),
        growth_period_hours=24,
    )


def _specs() -> pd.DataFrame:
    return pd.DataFrame(
        [
            ["Array", "Target", "PVD", "MO", "DEPO", 100.0, "S1", "EQ1-PM3", "%TRGTLIFE%_G_MAX"],
            ["Array", "Mask", "PVD", "MO", "DEPO", 100.0, "S2", "EQ2-PM4", "%MASKLIFE%_G_MAX"],
            ["Array", "Power", "PVD", "MO", "DEPO", 100.0, "S3", "EQ3-PM5", "%PRE_SPRT_KWH%"],
        ],
        columns=[
            "厂别", "备件类型", "设备类型", "膜层", "制程", "寿命规格",
            "站点", "机台号-腔室", "参数名称",
        ],
    )


def test_runtime_fabrication_uses_near_15_percent_increment() -> None:
    assert (
        get_equipment_runtime_config().fabrication_policy.update_increment_ratio
        == pytest.approx(0.15)
    )


def test_update_advances_with_a_deterministic_near_arithmetic_sequence() -> None:
    original = pd.DataFrame(
        {
            "step_id": ["S1", "S2", "S3"],
            "sub_equip_id": ["EQ1-PM3", "EQ2-PM4", "EQ3-PM5"],
            "param_name": [
                "P3_TRGTLIFE_G_MAX",
                "P4_MASKLIFE_G_MAX",
                "PM5_1_PRE_SPRT_KWH",
            ],
            "value": [20.0, 60.0, 97.0],
            "glass_start_time": pd.to_datetime(
                ["2026-07-18 08:00:00", "2026-07-18 09:00:00", "2026-07-18 10:00:00"]
            ),
        }
    )

    result = update_fabricated_snapshot(original, _specs(), _policy())
    repeated = update_fabricated_snapshot(original, _specs(), _policy())

    assert result.snapshot_df[["step_id", "sub_equip_id", "param_name"]].equals(
        original[["step_id", "sub_equip_id", "param_name"]]
    )
    assert result.snapshot_df["glass_start_time"].equals(
        original["glass_start_time"] + pd.Timedelta(days=1)
    )
    increments = (
        result.snapshot_df["value"].to_numpy()
        - original["value"].to_numpy()
    ) % 100.0
    assert all(14.25 <= increment <= 15.75 for increment in increments)
    assert len({round(increment, 6) for increment in increments}) > 1
    assert 11.25 <= result.snapshot_df.loc[2, "value"] <= 12.75
    pd.testing.assert_frame_equal(result.snapshot_df, repeated.snapshot_df)
    assert result.summary["updated_rows"] == 3
    assert result.summary["reset_rows"] == 1


def test_twelve_hour_period_advances_measurement_time_by_twelve_hours() -> None:
    policy = replace(_policy(), growth_period_hours=12)
    original = generate_fabricated_snapshot(
        _specs(), policy, as_of=pd.Timestamp("2026-09-08 08:00:00")
    ).snapshot_df
    result = update_fabricated_snapshot(original, _specs(), policy)
    assert result.snapshot_df["glass_start_time"].equals(
        original["glass_start_time"] + pd.Timedelta(hours=12)
    )


def test_regular_parts_keep_period_increment_after_wrap() -> None:
    policy = replace(_policy(), growth_period_hours=12)
    original = generate_fabricated_snapshot(
        _specs(), policy, as_of=pd.Timestamp("2026-09-08 08:00:00"),
    ).snapshot_df
    original["value"] = 97.0
    wrapped = update_fabricated_snapshot(original, _specs(), policy).snapshot_df
    advanced = update_fabricated_snapshot(wrapped, _specs(), policy).snapshot_df
    assert wrapped["value"].between(11.25, 12.75).all()
    assert (advanced["value"] - wrapped["value"]).between(14.25, 15.75).all()
    assert advanced["glass_start_time"].equals(
        original["glass_start_time"] + pd.Timedelta(hours=24),
    )
    assert original["value"].eq(97.0).all()


def test_fresh_future_snapshot_is_repaired_without_changing_values(tmp_path) -> None:
    now = pd.Timestamp.now().floor("s")
    original = generate_fabricated_snapshot(
        _specs(), _policy(), as_of=now + pd.Timedelta(days=5)
    ).snapshot_df
    path = write_fabricated_snapshot(original, _specs(), output_dir=tmp_path)
    ensure_fabricated_snapshot_file(_specs(), _policy(), output_dir=tmp_path, now=now)
    repaired = pd.read_parquet(path)
    assert repaired["glass_start_time"].max() <= now
    pd.testing.assert_series_equal(repaired["value"], original["value"])
    assert repaired["glass_start_time"].diff().equals(original["glass_start_time"].diff())


def test_file_update_uses_business_anchor_and_allows_force(tmp_path) -> None:
    now = pd.Timestamp("2026-07-21 12:00:00")
    generated = generate_fabricated_snapshot(
        _specs(), _policy(), as_of=now - pd.Timedelta(days=2)
    )
    snapshot_path = write_fabricated_snapshot(
        generated.snapshot_df,
        _specs(),
        output_dir=tmp_path,
    )
    start = now - pd.Timedelta(days=2)
    os.utime(snapshot_path, (now.timestamp(), now.timestamp()))

    skipped = update_fabricated_snapshot_file(
        _specs(),
        _policy(),
        output_dir=tmp_path,
        now=start + pd.Timedelta(hours=23),
    )
    assert skipped.updated is False
    pd.testing.assert_frame_equal(pd.read_parquet(snapshot_path), generated.snapshot_df)

    expired = update_fabricated_snapshot_file(
        _specs(),
        _policy(),
        output_dir=tmp_path,
        now=now,
    )
    assert expired.updated is True
    assert (pd.read_parquet(snapshot_path)["glass_start_time"] == (
        generated.snapshot_df["glass_start_time"] + pd.Timedelta(days=2)
    )).all()
    assert expired.summary["update_periods"] == 2

    forced = update_fabricated_snapshot_file(
        _specs(),
        _policy(),
        output_dir=tmp_path,
        now=now,
        force=True,
    )
    assert forced.updated is True
    assert forced.summary["reason"] == "forced"


def test_ensure_bootstraps_missing_snapshot_and_loader_maintains_it_automatically(
    tmp_path,
    monkeypatch,
) -> None:
    now = pd.Timestamp("2026-07-21 12:00:00")

    created = ensure_fabricated_snapshot_file(
        _specs(),
        _policy(),
        output_dir=tmp_path,
        now=now,
    )

    assert created.created is True
    assert created.updated is False
    assert created.summary["reason"] == "snapshot-created"
    assert created.path == build_fabricated_snapshot_path(_specs(), tmp_path)

    runtime = replace(
        get_equipment_runtime_config(),
        snapshot_dir=tmp_path,
        fabrication_policy=_policy(),
    )
    monkeypatch.setattr(data_loader, "get_equipment_runtime_config", lambda: runtime)
    stale_mtime = (now - pd.Timedelta(hours=25)).to_pydatetime().timestamp()
    os.utime(created.path, (stale_mtime, stale_mtime))
    before = pd.read_parquet(created.path)

    loaded = data_loader.load_fabricated_part_life_snapshot(
        _specs(),
        now=now,
    )

    assert loaded["glass_start_time"].max() <= now
    assert loaded["glass_start_time"].diff().equals(before["glass_start_time"].diff())


def test_report_snapshot_boundary_keeps_current_dates_despite_global_forward(
    monkeypatch,
) -> None:
    from src.shared_kernel.data_forward import DataForwardPolicy

    monkeypatch.setattr(
        data_loader.ConfigLoader, "get_data_forward_policy",
        lambda: DataForwardPolicy(enabled=True, offset_days=4),
    )
    as_of = pd.Timestamp("2026-08-10 12:00:00")
    source_real = pd.DataFrame(
        {
            "glass_start_time": [pd.Timestamp("2026-08-08 08:00:00")],
            "value": [42.0],
        }
    )
    source_fabricated = pd.DataFrame(
        {
            "glass_start_time": [pd.Timestamp("2026-08-09 09:00:00")],
            "value": [24.0],
        }
    )
    filtered_times: list[pd.Timestamp] = []

    monkeypatch.setattr(
        data_loader,
        "load_part_life_snapshot",
        lambda _db, _specs: source_real.copy(),
    )
    monkeypatch.setattr(
        data_loader,
        "load_fabricated_part_life_snapshot",
        lambda _specs, *, now: source_fabricated.copy(),
    )

    def capture_source_filter(
        frame: pd.DataFrame,
        *,
        as_of: pd.Timestamp,
        max_age_days: int,
    ) -> pd.DataFrame:
        del as_of, max_age_days
        filtered_times.extend(frame["glass_start_time"].tolist())
        return frame.copy()

    monkeypatch.setattr(
        data_loader,
        "filter_recent_part_life_measurements",
        capture_source_filter,
    )

    displayed_real, displayed_fabricated = (
        data_loader.load_report_part_life_snapshots(
            object(),
            _specs(),
            as_of=as_of,
            max_age_days=3,
        )
    )

    assert filtered_times == [pd.Timestamp("2026-08-08 08:00:00"), pd.Timestamp("2026-08-09 09:00:00")]
    assert displayed_real.loc[0, "glass_start_time"] == pd.Timestamp(
        "2026-08-08 08:00:00"
    )
    assert displayed_fabricated.loc[0, "glass_start_time"] == pd.Timestamp(
        "2026-08-09 09:00:00"
    )
    assert source_real.loc[0, "glass_start_time"] == pd.Timestamp(
        "2026-08-08 08:00:00"
    )
    assert source_fabricated.loc[0, "glass_start_time"] == pd.Timestamp(
        "2026-08-09 09:00:00"
    )


def test_update_rejects_malformed_and_unmappable_snapshots() -> None:
    malformed = pd.DataFrame({"step_id": ["S1"]})
    with pytest.raises(ValueError, match="missing fabricated snapshot columns"):
        update_fabricated_snapshot(malformed, _specs(), _policy())

    unmappable = pd.DataFrame({
        "step_id": ["UNKNOWN"],
        "sub_equip_id": ["UNKNOWN-PM1"],
        "param_name": ["UNKNOWN_PARAM"],
        "value": [1.0],
        "glass_start_time": pd.to_datetime(["2026-07-18 08:00:00"]),
    })
    with pytest.raises(ValueError, match="keys missing from specifications"):
        update_fabricated_snapshot(unmappable, _specs(), _policy())


def test_periods_survive_reloads_and_irregular_access(tmp_path):
    start = pd.Timestamp("2026-12-01 08:00:00")
    policy = replace(_policy(), growth_period_hours=12)
    specs = _specs()
    created = ensure_fabricated_snapshot_file(specs, policy, output_dir=tmp_path, now=start)
    initial = pd.read_parquet(created.path)
    for hours, expected in [(23, 1), (46, 2), (69, 2), (92, 2), (92, 0), (240, 13)]:
        os.utime(created.path, None)
        result = ensure_fabricated_snapshot_file(
            specs, policy, output_dir=tmp_path, now=start + pd.Timedelta(hours=hours),
        )
        assert result.summary["update_periods"] == expected
        frame = pd.read_parquet(created.path)
        anchor = start + pd.Timedelta(hours=hours // 12 * 12)
        assert pd.Timestamp(frame.attrs["last_advanced_at"]) == anchor
        assert frame.glass_start_time.equals(initial.glass_start_time + (anchor - start))
    single = update_fabricated_snapshot(initial, specs, policy, periods=20)
    pd.testing.assert_frame_equal(frame, single.snapshot_df)


def test_legacy_migration_repairs_dates_once_and_keeps_values(tmp_path):
    now = pd.Timestamp("2026-12-15 10:00:00")
    policy = replace(_policy(), growth_period_hours=12)
    specs = _specs()
    legacy = generate_fabricated_snapshot(specs, policy, as_of=now - pd.Timedelta(days=8)).snapshot_df
    legacy.attrs.clear()
    path = build_fabricated_snapshot_path(specs, tmp_path)
    legacy.to_parquet(path, index=False)
    first = ensure_fabricated_snapshot_file(specs, policy, output_dir=tmp_path, now=now)
    frame = pd.read_parquet(path)
    assert first.summary["update_periods"] == 0
    assert frame.glass_start_time.between(now - pd.Timedelta(days=3), now).all()
    assert frame.glass_start_time.diff().equals(legacy.glass_start_time.diff())
    pd.testing.assert_series_equal(frame.value, legacy.value)
    assert pd.Timestamp(frame.attrs["last_advanced_at"]) == now
    assert pd.Timestamp(frame.attrs["legacy_latest_at"]) == legacy.glass_start_time.max()
    again = ensure_fabricated_snapshot_file(specs, policy, output_dir=tmp_path, now=now)
    assert not again.updated


def test_business_period_does_not_follow_cache(monkeypatch):
    monkeypatch.setattr(data_loader.ConfigLoader, "get_snapshot_ttl_hours", lambda: 4)
    runtime = get_equipment_runtime_config()
    assert runtime.snapshot_ttl_hours == 4
    assert runtime.fabrication_policy.growth_period_hours == 12


@pytest.mark.parametrize("bad", [True, 0, -1, 2.5, 25])
def test_growth_period_must_fit_the_configured_window(bad):
    with pytest.raises(ValueError):
        replace(_policy(), growth_period_hours=bad)


def test_unrepairable_legacy_snapshot_is_not_overwritten(tmp_path):
    now = pd.Timestamp("2026-12-15 14:00")
    frame = generate_fabricated_snapshot(_specs(), _policy(), as_of=now).snapshot_df
    frame.attrs.clear()
    frame.loc[0, "glass_start_time"] = now - pd.Timedelta(days=8)
    path = write_fabricated_snapshot(frame, _specs(), output_dir=tmp_path)
    original = path.read_bytes()
    with pytest.raises(ValueError, match="spread"):
        ensure_fabricated_snapshot_file(_specs(), _policy(), output_dir=tmp_path, now=now)
    assert path.read_bytes() == original


def test_inspection_and_report_reject_stale_fallback_at_the_same_boundary(monkeypatch):
    from api.inspection.producers_auxiliary import _RefreshedPartsPort

    as_of = pd.Timestamp("2026-09-11 09:00:00")
    raw = pd.DataFrame({"glass_start_time": pd.to_datetime([
        "2026-09-08 08:59:59", "2026-09-08 09:00:00", "2026-09-11 09:00:01", None,
    ])})
    monkeypatch.setattr(data_loader, "load_part_life_snapshot", lambda *a: raw.copy())
    monkeypatch.setattr(data_loader, "load_fabricated_part_life_snapshot", lambda *a, **k: raw.copy())
    report = data_loader.load_report_part_life_snapshots(None, _specs(), as_of=as_of, max_age_days=3)
    inspection = _RefreshedPartsPort(None, raw).load_snapshots(_specs(), as_of=as_of, max_age_days=3)
    for frame in (*report, *inspection):
        pd.testing.assert_frame_equal(frame, raw.iloc[[1]])
