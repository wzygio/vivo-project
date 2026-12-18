"""Join only released capability alerts to version-checked weekly populations."""

from functools import lru_cache

from src.inline_domain.application.spc.sheet_membership import (
    SpcSheetMembershipQuery,
    SpcSheetMembershipUnavailable,
)
from src.inline_domain.core.monitor.current_cpk_detail import CPK_THRESHOLD


class WeeklyMembers:
    """Keep a bounded, request-local view across CPK and CPM."""

    def __init__(self, store, policy):
        self.read = lru_cache(maxsize=4)(store.read)
        self.query = SpcSheetMembershipQuery(self, policy_signature=policy)


def intersect_members(sheets, factory, members):
    members = set(members)
    inputs, glasses = [], []
    for sheet in sheets:
        if len(sheet) != 11:
            continue
        if factory == "ARRAY":
            if sheet not in members:
                continue
        elif factory in ("OLED", "TP"):
            halves = [sheet + suffix for suffix in ("1", "2") if sheet + suffix in members]
            if not halves:
                continue
            glasses.extend(halves)
        else:
            continue
        inputs.append({"type": "sheet", "id": sheet})
    return inputs, glasses


def capability_history(product, metric, sheets, factories, today, alerts, members):
    result = alerts.read(product, today, start_date="1900-01-01")
    if result["metadata"]["availability"] != "ready":
        raise ValueError("Capability publication missing")
    matches, verified, gaps = [], set(), set()
    for row in result["records"].to_dict("records"):
        factory = str(row["factory"]).upper()
        if factory not in factories:
            continue
        start, end = row["calendar_start"], row["calendar_end"]
        window = start.isoformat(), end.isoformat()
        value = float(row[metric])
        try:
            ids = members.sheet_ids(
                product=product,
                factory=factory,
                step_id=row["step_id"],
                parameter_name=row["param_name"],
                start_date=start,
                end_date=end,
                expected_period_start=row["period_start"],
                expected_period_end=row["period_end"],
                metric=metric,
                expected_value=value,
            )
        except SpcSheetMembershipUnavailable:
            gaps.add(window)
            continue
        verified.add(window)
        inputs, glasses = intersect_members(sheets, factory, ids)
        if inputs:
            matches.append(
                {
                    "matched_inputs": inputs,
                    "glass_ids": glasses,
                    "factory": factory,
                    "step_id": str(row["step_id"]),
                    "parameter": str(row["param_name"]),
                    "period": row["period_label"],
                    "evidence": [
                        {
                            "measure": metric.upper(),
                            "value": value,
                            "boundary": "lower",
                            "limit": CPK_THRESHOLD,
                        }
                    ],
                }
            )
    return {
        "status": "partial" if gaps else "hit" if matches else "no_match",
        "reason": "membership_unverified" if gaps else "",
        "windows": sorted(verified - gaps),
        "gaps": sorted(gaps),
        "matches": matches,
    }
