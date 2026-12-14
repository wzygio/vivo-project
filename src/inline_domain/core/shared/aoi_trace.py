"""AOI trend membership, derived only from each report's final parameter rows."""
from __future__ import annotations

from datetime import date
import hashlib
from math import isclose

import numpy as np
import pandas as pd

from .density_trend_alerts import RISE_FACTOR
from .density_trend_ledger import target_day

SCHEMA = 1
METRICS = ("target_density", "previous_density", "baseline_density", "target_sheet_qty")


def indicator_for(scope: str) -> str:
    return {"aoi_tt": "tt_name", "aoi_rs": "rs_code"}[scope]


def day_index(product: str, scope: str, reference: date, evaluation: pd.DataFrame,
              details: pd.DataFrame, policy: str, source_version: str) -> dict:
    """One day, including evaluated days without a trigger. No denominator members."""
    day = target_day(reference)
    indicator = indicator_for(scope)
    result = dict(schema=SCHEMA, product=product, scope=scope, target_date=day,
                  policy=policy, source_version=source_version, evaluation_count=len(evaluation),
                  evaluable_count=int(evaluation.daily_evaluable.sum()), events=[],
                  factories=["ARRAY", "OLED", "TP"], evaluable_factories=[])
    if evaluation.empty:
        return result
    if not (evaluation.prod_code.eq(product) & evaluation.target_date.eq(day)).all():
        raise ValueError("Mismatched AOI day")
    result["evaluable_factories"] = sorted(set(evaluation.loc[evaluation.daily_evaluable, "factory"]))
    hits = evaluation.loc[evaluation.is_alert.eq(True) & evaluation.daily_evaluable.eq(True)]
    if hits.empty:
        return result
    keys = ["factory", "step_id", indicator]
    timestamps = pd.to_datetime(details["start_time"], format="mixed", errors="coerce")
    selected = details.prod_code.eq(product) & timestamps.dt.normalize().eq(pd.Timestamp(day))
    if scope == "aoi_tt":
        selected &= details.particle_size.eq("Total")
    qty = "tt_qty" if scope == "aoi_tt" else "code_qty"
    selected &= np.isfinite(pd.to_numeric(details[qty], errors="coerce"))
    members = details.loc[selected, [*keys, "sheet_id"]].dropna().copy()
    for key in [*keys, "sheet_id"]:
        members[key] = members[key].astype(str).str.strip()
    grouped = members.loc[members.sheet_id.ne("")].groupby(keys)["sheet_id"].agg(
        lambda values: sorted(set(values))
    ).to_dict()
    for row in hits.to_dict("records"):
        factory, step, param = (str(row[key]).strip() for key in keys)
        result["events"].append(dict(
            factory=factory, step_id=step, parameter=param, previous_date=row["previous_date"],
            ids=grouped.get((factory, step, param), []),
            **{metric: float(row[metric]) for metric in METRICS},
        ))
    return result


def attach_members(scope, reference, evaluation, details, version):
    """Keep native cache payloads and the existing report/inspection publish contract."""
    if not evaluation.empty:
        product = evaluation.prod_code.iat[0]
        evaluation.attrs["aoi_membership"] = day_index(
            product, scope, reference, evaluation, details, "",
            hashlib.sha256(version.encode()).hexdigest(),
        )
    return evaluation


def verifies(item: dict, row: dict) -> bool:
    return (str(item["previous_date"]) == str(row["previous_date"])
            and all(isclose(float(item[key]), float(row[key]), rel_tol=1e-10) for key in METRICS))


def project_match(item: dict, day: str, source: str, sheets: set[str]) -> dict | None:
    """Return only matched input IDs, never the complete member set."""
    factory = item["factory"]
    glasses: list[str] = []
    if factory == "ARRAY":
        matched = sheets.intersection(item["ids"])
    elif factory in ("OLED", "TP"):
        glasses = sorted(g for g in item["ids"] if g.endswith(("1", "2")) and g[:-1] in sheets)
        matched = {g[:-1] for g in glasses}
    else:
        return None
    if not matched:
        return None
    evidence = [
        dict(measure=measure, value=item[measure], boundary=f"{base}*{RISE_FACTOR}",
             limit=item[base] * RISE_FACTOR)
        for measure, base in (("target_density", "previous_density"),
                              ("previous_density", "baseline_density"))
    ]
    return dict(factory=factory, step_id=item["step_id"], parameter=item["parameter"],
                matched_inputs=[dict(type="sheet", id=value) for value in sorted(matched)],
                glass_ids=glasses, period=day, source=source, evidence=evidence)
