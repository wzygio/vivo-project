"""SPC point decoration: original OOS limits, then a time-scoped central band."""

from __future__ import annotations

import math
from collections.abc import Iterable

import pandas as pd

from src.inline_domain.core.shared.decoration_window import decoration_window_mask
from src.inline_domain.core.shared.auto_decoration import parameter_exemption_mask
from src.inline_domain.core.shared.sheet_oos_decoration import (
    SHEET_POINT_DECORATION_SIGNATURE,
    clip_point_values_to_limits,
    _exclude_delete_flagged_measurements,
    _normalize_flag_action,
    prepare_point_decoration,
    specification_span,
)

SpcPointDecorationPolicy = tuple[float, str, str]
SPC_POINT_DECORATION_SIGNATURE = f"{SHEET_POINT_DECORATION_SIGNATURE}:spc-point-v4-exemptions"


def normalize_spc_decisions(frame: pd.DataFrame) -> pd.DataFrame:
    result = frame.copy()
    if "flag" in result:
        result["flag"] = result["flag"].map(_normalize_flag_action)
    return result


def _apply_spc_special_decoration(
    points: pd.DataFrame, point_policy: SpcPointDecorationPolicy,
) -> pd.DataFrame:
    """Use original spec bounds and traditional output values for the central-band pass."""
    fraction, start_date, end_date = point_policy
    if isinstance(fraction, bool) or not math.isfinite(fraction) or not 0 < fraction <= 1:
        raise ValueError("SPC central_fraction must be in (0, 1]")
    active = decoration_window_mask(points["sheet_start_time"], (start_date, end_date))
    limits = points.reindex(columns=["usl", "lsl"]).apply(pd.to_numeric, errors="coerce")
    upper, lower = limits["usl"], limits["lsl"]
    spans = pd.Series(
        [specification_span(lo, hi) for lo, hi in zip(lower, upper)], index=points.index,
        dtype=float,
    )
    inset = spans * (1 - fraction) / 2
    return clip_point_values_to_limits(
        points, lower + inset, upper - inset, eligible=active, span=spans * fraction,
    )


def apply_spc_point_decoration(
    measurements: pd.DataFrame, specs: pd.DataFrame, decisions: pd.DataFrame,
    *, point_policy: SpcPointDecorationPolicy | None = None,
    exempt_param_name_contains: Iterable[str] = (),
) -> pd.DataFrame:
    """Apply traditional OOS clipping before the optional SPC central-band pass.

    Delete suppresses public point records. False preserves their original values.
    """
    measurements = _exclude_delete_flagged_measurements(measurements, decisions)
    if measurements.empty or specs.empty:
        return measurements.copy()
    prepared = prepare_point_decoration(measurements, specs, decisions)
    prepared["_decorate"] &= ~parameter_exemption_mask(prepared, "param_name", exempt_param_name_contains)
    limits = prepared.reindex(columns=["usl", "lsl"]).apply(pd.to_numeric, errors="coerce")
    traditional = clip_point_values_to_limits(
        prepared, limits["lsl"], limits["usl"],
    )
    decorated = (
        _apply_spc_special_decoration(traditional, point_policy)
        if point_policy is not None else traditional
    )
    return decorated.drop(columns="_decorate")
