"""Match requested IDs and verify each recorded threshold crossing."""

from __future__ import annotations

from datetime import datetime
from math import isfinite

import pandas as pd

FACTORS = {
    "SPC": ("OOC", "OOS"),
    "AOI_TT": ("OOC", "OOS"),
    "AOI_RS": ("OOC", "OOS"),
    "Q-Time": ("ARRAY", "OLED"),
}


def identifier(value: object) -> str:
    if pd.isna(value) or not str(value).strip():
        raise ValueError("Missing identity")
    return str(value).strip()


def matched_ids(ids: dict, kind: str, point: str) -> list[str]:
    if kind not in ("sheet", "lot"):
        raise ValueError("Unknown point type")
    requested = ids.get(kind, {})
    matches = [point] if point in requested else []
    if kind == "lot" and len(point) == 11 and point[:9] in requested:
        matches.append(point[:9])
    return matches


def _crossings(domain, event, row):
    """Verify a selected observation against its recorded limit, including both SPC tails."""
    if domain == "Q-Time":
        pairs = [("wait_time", "q_spec")]
    elif domain == "SPC":
        pairs = (
            [("sheet_max", "usl"), ("sheet_min", "lsl")]
            if event == "OOS"
            else [("sheet_mean", "ucl"), ("sheet_mean", "lcl")]
        )
    elif domain == "AOI_TT":
        pairs = [("tt_qty", "usl" if event == "OOS" else "ucl")]
    else:
        pairs = [("value", "spec")] if event == "OOS" else [("value", "ucl"), ("value", "lcl")]
    evidence = []
    for measure, boundary in pairs:
        if pd.isna(row[boundary]):
            continue
        value, limit = float(row[measure]), float(row[boundary])
        if not isfinite(value) or not isfinite(limit) or (boundary == "q_spec" and limit <= 0):
            raise ValueError("Invalid measurement")
        if value < limit if boundary in ("lsl", "lcl") else value > limit:
            evidence.append({"measure": measure, "value": value, "boundary": boundary, "limit": limit})
    if not evidence:
        raise ValueError("Inconsistent alert evidence")
    return evidence


def _matches(frame, domain, event, ids, factories):
    hits = []
    for row in frame.to_dict("records"):
        if domain == "Q-Time":
            kind, point, factory = "lot", row["lot_id"], row["shop"]
            parameter, step = row["step_desc"], row["f_step"]
            stamp = datetime.strptime(str(row["timekey"])[:14], "%Y%m%d%H%M%S")
        else:
            factory, step = row["factory"], row["step_id"]
            if domain == "SPC":
                kind, point, parameter = "sheet", row["sheet_id"], row["param_name"]
            else:
                kind, point = row["chart_kind"], row["point_id"]
                parameter = row["tt_name" if domain == "AOI_TT" else "rs_code"]
            stamp = row["start_time" if domain == "AOI_TT" else "sheet_start_time"]
        factory = identifier(factory).upper()
        if factory not in factories:
            continue
        point = identifier(point)
        matches = matched_ids(ids, kind, point)
        if matches:
            hits.append(
                {
                    "entity_type": kind,
                    "entity_id": point,
                    "matched_ids": matches,
                    "factory": factory,
                    "step_id": identifier(step),
                    "parameter": identifier(parameter),
                    "occurred_at": pd.Timestamp(stamp).isoformat(),
                    "evidence": _crossings(domain, event, row),
                }
            )
    return hits
