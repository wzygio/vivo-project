"""Read-only joins over retained public Inline and Q-Time results."""

from __future__ import annotations

import json
from datetime import datetime
from math import isfinite
from zoneinfo import ZoneInfo

import pandas as pd

from src.indicator_domain.application.qtime.errors import QTimeDecorationAccessError
from src.indicator_domain.composition import build_qtime_alert_results
from src.inline_domain.composition import build_limit_alert_query
from src.shared_kernel.core.alert_history import merge_alert_coverage
from src.shared_kernel.infrastructure.api_workbook_cache import (
    BoundedWorkbookCache,
    WorkbookVersionError,
)
from src.shared_kernel.infrastructure.public_visibility import DISPLAY_NAMES, hidden_row

FACTORS = {
    "SPC": ("OOC", "OOS"),
    "AOI_TT": ("OOC", "OOS"),
    "AOI_RS": ("OOC", "OOS"),
    "Q-Time": ("ARRAY", "OLED"),
}
ZONE = ZoneInfo("Asia/Shanghai")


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


def _inline(product, domain, event, reader, today):
    query = build_limit_alert_query(domain.lower(), event, workbook_reader=reader, strict_empty=True)
    result = query.read(domain.lower(), product, today, start_date="1900-01-01", end_date=today.isoformat())
    if result["metadata"]["availability"] != "ready":
        raise ValueError("No publication")
    return result["records"], {"published_at": result["metadata"]["published_at"]}


def _qtime(product, shop, reader, today):
    publication = build_qtime_alert_results(workbook_reader=reader)
    sheets = publication.store.read()
    if sheets is None:
        raise ValueError("No Q-Time publication")
    meta = sheets["__meta__"]
    rows = meta.loc[meta["shop"] == shop]
    if len(rows) != 1:
        raise ValueError("Missing coverage")
    row = rows.iloc[0]
    windows = (
        json.loads(row.coverage_windows)
        if row.get("decision_schema") == 3
        else [[pd.Timestamp(v).date().isoformat() for v in (row.coverage_start, row.coverage_end)]]
    )
    windows = merge_alert_coverage(windows)
    frames = []
    for start, end in windows:
        result = publication.read(
            product, today, shops=(shop,), start_date=start, end_date=end, check_freshness=False
        )
        if result["state"] not in ("ok", "alert") or not result["release_evidence"]:
            raise ValueError("Invalid Q-Time result")
        frames.append(result["release_records"])
    if not frames:
        raise ValueError("No covered window")
    return pd.concat(frames, ignore_index=True), {"coverage": windows}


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


def _factor(product, domain, event, ids, factories, reader, today):
    if hidden_row(reader, DISPLAY_NAMES[domain], product):
        return {"status": "no_match", "matches": []}
    if domain == "Q-Time":
        frame, metadata = _qtime(product, event, reader, today)
    else:
        frame, metadata = _inline(product, domain, event, reader, today)
    if domain == "AOI_RS" and event == "OOC" and frame.empty:
        return dict(status="no_control_limit", matches=[], **metadata)
    matches = _matches(frame, domain, event, ids, factories)
    return dict(status="hit" if matches else "no_match", matches=matches, **metadata)


def lookup(product, ids, factories, domains, *, reader=None, today=None, factors=()):
    reader = reader or BoundedWorkbookCache()
    today = today or datetime.now(ZONE).date()
    ids = {kind: frozenset(values) for kind, values in ids.items()}
    results = {}
    for domain, events in FACTORS.items():
        for event in events:
            name = f"{domain}-{event}"
            if factors and name not in factors:
                continue
            applicable = (
                ids["lot"]
                if domain == "Q-Time"
                else ids["sheet"]
                if domain == "SPC"
                else ids["lot"] or ids["sheet"]
            )
            if not applicable or domain not in domains or (domain == "Q-Time" and event not in factories):
                results[name] = {"status": "not_applicable", "matches": []}
                continue
            for attempt in range(2):
                try:
                    results[name] = _factor(product, domain, event, ids, factories, reader, today)
                    break
                except WorkbookVersionError:
                    if not attempt:
                        continue
                    results[name] = {"status": "unavailable", "matches": [], "reason": "source_changed"}
                except (OSError, ValueError, TypeError, KeyError, OverflowError, QTimeDecorationAccessError):
                    results[name] = {"status": "unavailable", "matches": [], "reason": "result_unavailable"}
                break
    return results
