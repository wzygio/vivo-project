"""Business-period maintenance for fabricated critical-parts snapshots."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.infrastructure.parquet_snapshot import publish_parquet
from src.equipment_domain.core.parts_identity import build_fabricated_param_name
from src.equipment_domain.infrastructure.fake_data import (
    FabricationPolicy,
    SNAPSHOT_COLUMNS,
    build_fabricated_snapshot_path,
    generate_fabricated_snapshot,
    materialize_param_name,
    stable_unit_fraction,
)


@dataclass(frozen=True)
class FabricatedUpdateResult:
    """Updated fabricated snapshot and an auditable summary."""

    snapshot_df: pd.DataFrame
    summary: dict[str, Any]


@dataclass(frozen=True)
class FabricatedFileUpdateOutcome:
    """Result of applying the growth policy to one snapshot file."""

    path: Path
    updated: bool
    summary: dict[str, Any]
    created: bool = False


def _build_lifetime_by_key(spec_df: pd.DataFrame) -> dict[tuple[str, str, str], float]:
    required = {"站点", "机台号-腔室", "参数名称", "寿命规格"}
    missing = sorted(required.difference(spec_df.columns))
    if missing:
        raise ValueError(f"missing update specification columns: {missing}")

    lifetime_by_key: dict[tuple[str, str, str], float] = {}
    for _, spec_row in spec_df.iterrows():
        station = str(spec_row.get("站点", "")).strip()
        machine = str(spec_row.get("机台号-腔室", "")).strip()
        lifetime = pd.to_numeric(spec_row.get("寿命规格"), errors="coerce")
        if not station or not machine or pd.isna(lifetime) or float(lifetime) <= 0:
            continue
        raw_param = spec_row.get("参数名称")
        param_pattern = "" if raw_param is None or bool(pd.isna(raw_param)) else str(raw_param).strip()
        param_name = (
            materialize_param_name(param_pattern, machine)
            if param_pattern
            else build_fabricated_param_name(spec_row)
        )
        key = (station, machine, param_name)
        previous = lifetime_by_key.get(key)
        if previous is not None and not np.isclose(previous, float(lifetime)):
            raise ValueError(f"conflicting life specifications for fabricated key: {key}")
        lifetime_by_key[key] = float(lifetime)
    return lifetime_by_key


def _validated_inputs(
    snapshot_df: pd.DataFrame, spec_df: pd.DataFrame,
) -> tuple[pd.DataFrame, list[tuple[str, str, str]], dict[tuple[str, str, str], float], pd.Series, pd.Series]:
    missing = [column for column in SNAPSHOT_COLUMNS if column not in snapshot_df.columns]
    if missing:
        raise ValueError(f"missing fabricated snapshot columns: {missing}")
    if snapshot_df.empty:
        raise ValueError("fabricated snapshot is empty")

    updated = snapshot_df.loc[:, SNAPSHOT_COLUMNS].copy()
    keys = list(
        updated[["step_id", "sub_equip_id", "param_name"]].itertuples(
            index=False,
            name=None,
        )
    )
    if len(keys) != len(set(keys)):
        raise ValueError("fabricated snapshot contains duplicate keys")

    lifetime_by_key = _build_lifetime_by_key(spec_df)
    missing_keys = [key for key in keys if key not in lifetime_by_key]
    if missing_keys:
        raise ValueError(f"fabricated snapshot keys missing from specifications: {missing_keys[:5]}")

    values = pd.to_numeric(updated["value"], errors="coerce")
    times = pd.to_datetime(updated["glass_start_time"], errors="coerce")
    if values.isna().any() or not np.isfinite(values).all():
        raise ValueError("fabricated snapshot contains invalid values")
    if times.isna().any():
        raise ValueError("fabricated snapshot contains invalid measurement times")

    return updated, keys, lifetime_by_key, values, times


def update_fabricated_snapshot(
    snapshot_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    policy: FabricationPolicy,
    *,
    periods: int = 1,
) -> FabricatedUpdateResult:
    """Advance a snapshot through deterministic, near-arithmetic growth steps."""
    if isinstance(periods, bool) or not isinstance(periods, int) or periods <= 0:
        raise ValueError("update periods must be a positive integer")
    updated, keys, lifetime_by_key, values, times = _validated_inputs(snapshot_df, spec_df)
    reset_rows = 0
    current_values = values.astype(float).to_numpy(copy=True)
    current_times = pd.Series(times, index=updated.index)
    for _ in range(periods):
        next_times = current_times + pd.Timedelta(hours=policy.growth_period_hours)
        next_values: list[float] = []
        for key, current_value, next_time in zip(
            keys,
            current_values,
            next_times,
            strict=True,
        ):
            lifetime = lifetime_by_key[key]
            variation = 0.95 + 0.10 * stable_unit_fraction(
                "daily-increment",
                *key,
                pd.Timestamp(next_time).isoformat(),
                seed=policy.random_seed,
            )
            increment = lifetime * policy.update_increment_ratio * variation
            candidate = float(current_value) + increment
            if candidate >= lifetime:
                reset_low, reset_high = policy.reset_ratio_range
                candidate = candidate % lifetime
                candidate = float(
                    np.clip(candidate, lifetime * reset_low, lifetime * reset_high)
                )
                reset_rows += 1
            next_values.append(candidate)
        current_values = np.asarray(next_values, dtype=float)
        current_times = next_times

    updated["value"] = pd.Series(current_values, index=updated.index, dtype=float)
    updated["glass_start_time"] = current_times
    if "last_advanced_at" in updated.attrs:
        anchor = _normalize_timestamp(updated.attrs["last_advanced_at"], name="last_advanced_at")
        updated.attrs["last_advanced_at"] = (
            anchor + pd.Timedelta(hours=policy.growth_period_hours * periods)
        ).isoformat()
    return FabricatedUpdateResult(
        snapshot_df=updated,
        summary={
            "updated_rows": int(len(updated)),
            "reset_rows": int(reset_rows),
            "random_seed": int(policy.random_seed),
            "update_periods": periods,
            "update_mode": "deterministic-near-arithmetic",
        },
    )


def _normalize_timestamp(value: pd.Timestamp, *, name: str) -> pd.Timestamp:
    timestamp = pd.Timestamp(value)
    if pd.isna(timestamp):
        raise ValueError(f"{name} must be a valid timestamp")
    if timestamp.tzinfo is not None:
        timestamp = timestamp.tz_localize(None)
    return timestamp


def _maintain_snapshot(
    path: Path,
    specs: pd.DataFrame,
    policy: FabricationPolicy,
    now: pd.Timestamp,
    *,
    force: bool,
    create: bool,
    measurement_end: pd.Timestamp,
) -> FabricatedFileUpdateOutcome:
    """Read and publish the measurements and their business clock as one generation."""
    step = pd.Timedelta(hours=policy.growth_period_hours)
    created = not path.exists()
    if created and not create:
        raise FileNotFoundError(f"fabricated snapshot not found: {path}")

    summary = {"updated_rows": 0, "reset_rows": 0}
    if created:
        generated = generate_fabricated_snapshot(specs, policy, as_of=measurement_end)
        frame = generated.snapshot_df
        summary.update(generated.summary)
    else:
        frame = pd.read_parquet(path)
    if frame.empty or not set(SNAPSHOT_COLUMNS).issubset(frame.columns):
        raise ValueError("Empty or incomplete fabricated snapshot")
    times = pd.to_datetime(frame["glass_start_time"], errors="raise")
    if times.isna().any():
        raise ValueError("Invalid fabricated measurement times")

    # A legacy file has no reliable period count. Preserve its values and phase
    # differences, recording the old maximum so original times are recoverable.
    legacy = "last_advanced_at" not in frame.attrs
    if legacy:
        frame.attrs["legacy_latest_at"] = times.max().isoformat()
    anchor = now if created or legacy else _normalize_timestamp(
        frame.attrs["last_advanced_at"], name="last_advanced_at",
    )
    elapsed = max(now - anchor, pd.Timedelta(0))
    completed = elapsed // step
    periods = 1 if force else completed
    if periods:
        result = update_fabricated_snapshot(frame, specs, policy, periods=periods)
        summary.update(result.summary)
        frame = result.snapshot_df
        times = frame["glass_start_time"]

    # A forced step consumes at most one period. An early forced step must
    # neither put the clock in the future nor discard a partial period.
    advanced = min(now, anchor + step * min(periods, completed))
    start = now - pd.Timedelta(days=policy.max_age_days)
    repair = times.min() < start or times.max() > now
    if repair:
        times = times + (measurement_end - times.max())
        if times.min() < start:
            raise ValueError("Fabricated time spread exceeds the reporting window")
        frame["glass_start_time"] = times

    changed = created or legacy or repair or periods > 0 or anchor > now
    if changed:
        if not periods and not created:
            _validated_inputs(frame, specs)
        frame.attrs["last_advanced_at"] = advanced.isoformat()
        publish_parquet(path, frame.loc[:, SNAPSHOT_COLUMNS])

    reason = "snapshot-valid"
    if created:
        reason = "snapshot-created"
    elif force:
        reason = "forced"
    elif legacy:
        reason = "legacy-migrated"
    elif periods:
        reason = "periods-advanced"
    elif repair or anchor > now:
        reason = "time-repaired"
    return FabricatedFileUpdateOutcome(
        path=path, created=created, updated=changed and not created,
        summary={
            **summary, "reason": reason, "update_periods": periods,
            "growth_period_hours": policy.growth_period_hours,
            "last_advanced_at": advanced.isoformat(),
            "age_hours": elapsed.total_seconds() / 3600,
            "time_repaired": bool(repair),
        },
    )


def update_fabricated_snapshot_file(
    spec_df: pd.DataFrame,
    policy: FabricationPolicy,
    *,
    output_dir: str | Path,
    now: pd.Timestamp,
    force: bool = False,
) -> FabricatedFileUpdateOutcome:
    """Manual maintenance never creates a missing snapshot."""
    path = build_fabricated_snapshot_path(spec_df, output_dir)
    current = _normalize_timestamp(now, name="now")
    with publication_lock(path):
        return _maintain_snapshot(
            path, spec_df, policy, current, force=force, create=False, measurement_end=current,
        )


def ensure_fabricated_snapshot_file(
    spec_df: pd.DataFrame,
    policy: FabricationPolicy,
    *,
    output_dir: str | Path,
    now: pd.Timestamp,
    measurement_end: pd.Timestamp | None = None,
) -> FabricatedFileUpdateOutcome:
    """Bootstrap or advance a snapshot under the shared page/inspection lock."""
    current = _normalize_timestamp(now, name="now")
    end = current if measurement_end is None else min(current, measurement_end)
    path = build_fabricated_snapshot_path(spec_df, output_dir)
    with publication_lock(path):
        return _maintain_snapshot(
            path, spec_df, policy, current, force=False, create=True, measurement_end=end,
        )
