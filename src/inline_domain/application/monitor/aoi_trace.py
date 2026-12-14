"""Read only committed day shards or independently identified offline replay rows."""
from __future__ import annotations

from datetime import timedelta
import json

from src.inline_domain.core.shared.aoi_trace import indicator_for, project_match, verifies
from src.inline_domain.core.shared.density_trend_ledger import target_day


def _periods(days):
    windows = []
    for day in days:
        if not windows or windows[-1][1] + timedelta(days=1) != day:
            windows.append([day, day])
        else:
            windows[-1][1] = day
    return [[str(start), str(end)] for start, end in windows]


def _resolve_day(data, day, rows, factories, sheets, source, *, latest, release_replay):
    hits = []
    pending = {key for key, row in rows.items() if row["is_alert"] and row["flag"] is False}
    seen = set()
    for event in data["events"]:
        key = (event["factory"], event["step_id"], event["parameter"])
        if key[0] not in factories:
            continue
        if key in seen:
            raise ValueError("Duplicate AOI event")
        seen.add(key)
        row = rows.get(key)
        if row is not None:
            # A retraction or an absent decision always takes precedence over replay.
            if row["flag"] is not False or not row["is_alert"] or not row["daily_evaluable"]:
                continue
            if not verifies(event, row):
                raise ValueError("AOI evidence changed")
            pending.discard(key)
        elif source == "official" or latest:
            raise ValueError("AOI day key missing")
        elif not release_replay:
            continue
        if not event["ids"]:
            raise ValueError("AOI membership unavailable")
        hit = project_match(event, day, source, sheets)
        if hit:
            hits.append(hit)
    if pending:
        raise ValueError("Incomplete AOI membership index")
    return hits


def query_history(product, scope, sheets, factories, today, publisher, read_day, *, release_replay=True):
    """Cover four complete ISO weeks plus elapsed days of the current week."""
    start = today - timedelta(days=28 + today.weekday())
    inputs = set(sheets)
    requested = set(factories) & {"ARRAY", "OLED", "TP"}
    missing = dict(status="unavailable", reason="membership_unavailable", windows=[], matches=[],
                   gaps=[[str(start), target_day(today)]])
    try:
        store = publisher.store
        before = store.signature()
        publication = store.read(product)
        if before != store.signature():
            before = store.signature()
            publication = store.read(product)
        if publication is None:
            return missing
        history, meta = publication
        if (meta["status"] != "success" or meta["product"] != product
                or meta["policy"] != publisher.policy or indicator_for(scope) not in history):
            return missing
        official = meta.get("member_versions")
        tokens = json.loads(official) if isinstance(official, str) and official else {}
        if not isinstance(tokens, dict):
            return missing
        latest = target_day(meta["reference_date"])
        ledger = {}
        for row in history.loc[history.factory.isin(factories)].to_dict("records"):
            key = (row["factory"], row["step_id"], row[indicator_for(scope)])
            ledger.setdefault(row["target_date"], {})[key] = row
        days, matches, gaps = [], [], []
        limited, frozen = False, False
        for offset in range((today - start).days):
            current = start + timedelta(days=offset)
            day = str(current)
            source = "official" if day in tokens else "replay"
            try:
                data = read_day(source, scope, product, day, publisher.policy, tokens.get(day))
                allowed = requested.intersection(data["factories"])
                if allowed != requested:
                    limited = True
                if data.get("spec_source") == "verified_snapshot":
                    frozen = True
                if not allowed.intersection(data["evaluable_factories"]):
                    gaps.append(current)
                    continue
                rows = {k: row for k, row in ledger.get(day, {}).items() if k[0] in allowed}
                hits = _resolve_day(data, day, rows, allowed, inputs, source,
                                    latest=day == latest, release_replay=release_replay)
            except (OSError, KeyError, ValueError, TypeError, OverflowError):
                gaps.append(current)
                continue  # Missing or inconsistent days are excluded from coverage below.
            matches.extend(hits)
            days.append(current)
        if not days or before != store.signature():
            return missing
    except (OSError, KeyError, ValueError, TypeError, OverflowError):
        return missing
    partial = bool(gaps) or limited or frozen
    status = "partial" if partial else "hit" if matches else "no_match"
    reason = ("factory_coverage_incomplete" if limited else "snapshot_specifications" if frozen
              else "membership_incomplete" if gaps else "")
    return dict(status=status, reason=reason, windows=_periods(days), gaps=_periods(gaps),
                matches=matches)
