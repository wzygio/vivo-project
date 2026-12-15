"""Compare volume and quality within one selected product, module and factory."""
from collections.abc import Callable, Iterator
from math import isfinite

import numpy as np
import pandas as pd

MIN_COUNT = 3
VOLUME_LIFT = 1.25
AOI_LIFT = 1.25
CAPABILITY_LIMIT = 1.33
CAPABILITY_GAP = 0.10
WAIT_PERCENT = 80
WAIT_GAP = 10
KEY = ["step", "parameter"]


def _finite(value: float) -> float | None:
    return float(value) if pd.notna(value) and isfinite(value) else None


def _worse(module: str, value: float, baseline: float) -> bool:
    if module == "SPC":
        return value < CAPABILITY_LIMIT and value <= baseline - CAPABILITY_GAP
    if module == "Q-Time":
        return value >= WAIT_PERCENT and value >= baseline + WAIT_GAP
    return value > 0 and value >= baseline * AOI_LIFT


def judge(module: str, groups: list[dict]) -> list[dict]:
    """A leave-one-group-out reference prevents a large group diluting its own signal."""
    total = sum(g["count"] for g in groups)
    comparable = [g for g in groups if g["value"] is not None and g["count"] >= MIN_COUNT]
    weight = sum(g["count"] for g in comparable)
    amount = sum(g["count"] * g["value"] for g in comparable)
    occupied = sum(g["count"] > 0 for g in groups)
    result = []
    for group in groups:
        count, value = group["count"], group["value"]
        share = count / total if total else 0.0
        baseline = None
        decision = "insufficient"
        if count >= MIN_COUNT and value is not None and weight > count:
            baseline = (amount - count * value) / (weight - count)
            large = share * occupied >= VOLUME_LIFT
            decision = "concentrated" if large and _worse(module, value, baseline) else "not_concentrated"
        result.append(dict(group, share=share, baseline=baseline, decision=decision))
    return result


def _series(stats: pd.DataFrame, module: str, dimension: str, unit: str) -> Iterator[dict]:
    for (step, parameter, period), rows in stats.groupby([*KEY, "period"], sort=True):
        groups = [
            dict(label=str(row.label), count=int(row.count), value=_finite(row.value),
                 cpk=_finite(getattr(row, "cpk", None)), cpm=_finite(getattr(row, "cpm", None)))
            for row in rows.sort_values("label").itertuples(index=False)
        ]
        yield dict(step_id=step, parameter=parameter, period=period, dimension=dimension,
                   unit=unit, groups=judge(module, groups))


def _spc_stats(points: pd.DataFrame, sigma_source: str, capability: Callable) -> pd.DataFrame:
    keys = [*KEY, "period", "label"]
    means = points.groupby([*keys, "carrier"], sort=False).value.mean()
    # Match the report's Series reducers, including near-constant point populations.
    stats = means.groupby(level=keys).agg(count="size", mean=lambda values: values.mean())
    grouped = points.groupby(keys)
    source = grouped.value if sigma_source == "point_value" else means.groupby(level=keys)
    stats["sigma"] = source.agg(lambda values: values.std(ddof=1))
    limits = grouped.agg(usl=("usl", "first"), lsl=("lsl", "first"))
    stats = stats.join(limits)
    pairs = [capability(r.mean, r.sigma, r.usl, r.lsl) for r in stats.itertuples()]
    stats["cpk"] = [_finite(cpk) for cpk, _ in pairs]
    stats["cpm"] = [_finite(cpm) for _, cpm in pairs]
    stats["value"] = [min(valid) if (valid := [v for v in pair if _finite(v) is not None]) else None
                      for pair in pairs]
    return stats.reset_index()


def _daily(frame: pd.DataFrame, module: str) -> pd.DataFrame:
    keys = [*KEY, "day"]
    if module == "Q-Time":
        eligible = frame.spec.gt(0) & frame.value.ge(0) & np.isfinite(frame.spec) & np.isfinite(frame.value)
        ratios = (frame.value * 100 / frame.spec).where(eligible)
        stats = frame.assign(ratio=ratios).groupby(keys).agg(
            count=("carrier", "nunique"), valid=("ratio", "count"), value=("ratio", "mean"))
        stats.loc[stats.valid != stats["count"], "value"] = np.nan
        return stats.reset_index()
    # TT tests are their own population. RS has an independent passage population.
    rs = module == "AOI_RS"
    tests = frame.loc[frame.parameter.eq("")] if rs else frame
    counts = tests.groupby(["step", "day"]).carrier.nunique().rename("count").reset_index()
    details = frame.loc[frame.parameter.ne("")]
    totals = details.groupby(keys).value.sum().rename("total").reset_index()
    if rs:
        # Cross only the selected codes with observed station-days, never with individual carriers.
        codes = pd.DataFrame(frame.attrs["codes"], columns=KEY)
        axis = counts.merge(codes, on="step")
        stats = totals.merge(axis, on=keys, how="outer")
        stats["total"] = stats.total.fillna(0)
    else:
        stats = totals.merge(counts, on=["step", "day"], how="left")
    stats["count"] = stats["count"].fillna(0).astype(int)
    stats["value"] = stats.total / stats["count"].replace(0, np.nan)
    return stats


def analyze(frame: pd.DataFrame, module: str, factory: str, sigma_source: str,
            capability: Callable) -> Iterator[dict]:
    if frame.empty:
        return
    unit = "Sheet" if factory == "ARRAY" else "Glass"
    if module != "SPC":
        stats = _daily(frame, module).rename(columns={"day": "label"}).assign(period="")
        yield from _series(stats, module, "day", "Lot" if module == "Q-Time" else unit)
        return
    weeks = pd.to_datetime(frame.day).dt.strftime("%G-W%V")
    weekly = _spc_stats(frame.assign(period="", label=weeks), sigma_source, capability)
    yield from _series(weekly, module, "week", unit)
    traced = frame.loc[frame.chamber.notna()]
    if not traced.empty:
        chamber = _spc_stats(traced.assign(period=weeks, label=traced.chamber), sigma_source, capability)
        yield from _series(chamber, module, "chamber", unit)
