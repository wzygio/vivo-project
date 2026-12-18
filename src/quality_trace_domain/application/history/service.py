"""Read-only cross-domain orchestration over authorized, explicit ID batches."""

from src.quality_trace_domain.application.history.id_history import FACTORS
from src.quality_trace_domain.application.lot_sheets import resolve_lots
from src.quality_trace_domain.core.history.events import public_event

TRENDS = {
    "SPC-CPK": "SPC",
    "SPC-CPM": "SPC",
    "AOI_TT-TREND": "AOI_TT",
    "AOI_RS-TREND": "AOI_RS",
    "IQC-LIFETIME": "IQC_LIFETIME",
    "IQC-MATERIAL": "IQC_MATERIAL",
}


def query_lot_history(product, lots, *, lookup_sheets, read_history):
    """Keep direct Lot events and link Sheet evidence back to the submitted Lots."""
    mapping = resolve_lots(product, lots, lookup_sheets)
    parents = {sheet: lot for lot, sheets in (mapping or {}).items() for sheet in sheets}
    data = read_history({"lot": lots, "sheet": tuple(parents)})
    for event in data["matches"]:
        refs = event["matched_inputs"]
        sheets = [ref["id"] for ref in refs if ref["type"] == "sheet"]
        if sheets:
            event["matched_sheet_ids"] = sheets
            matched = dict.fromkeys(
                parents[ref["id"]] if ref["type"] == "sheet" else ref["id"] for ref in refs
            )
            event["matched_inputs"] = [{"type": "lot", "id": lot} for lot in matched]
    if not parents:
        for item in data["coverage"]:
            if item["status"] == "not_applicable" and (
                item["section"] == "trend_history" or item["factor"].startswith("SPC-")
            ):
                item["reason"] = "lot_sheets_unavailable" if mapping is None else "lot_sheets_empty"
    return {**data, "lot_sheets": mapping}


def query_history(
    product,
    ids,
    sections,
    factories,
    domains,
    today,
    *,
    id_query,
    trend_query,
    factors=(),
    history_start=None,
    history_end=None,
):
    events, coverage = {}, []

    def collect(section, factor, result):
        from src.quality_trace_domain.core.history.window import select_window

        status, windows, gaps, rows = select_window(result, history_start, history_end)
        coverage.append(
            {
                "section": section,
                "factor": factor,
                "status": status,
                "reason": result.get("reason", ""),
                "windows": windows,
                "gaps": gaps,
            }
        )
        for row in rows:
            event = public_event(product, section, factor, row)
            events[event["event_id"]] = event

    if "id_history" in sections:
        results = id_query(product, ids, factories, domains, today=today, factors=factors)
        for domain, kinds in FACTORS.items():
            if domain not in domains:
                continue
            for kind in kinds:
                if domain == "Q-Time" and kind not in factories:
                    continue
                factor = domain + "-" + kind
                if factors and factor not in factors:
                    continue
                collect("id_history", factor, results[factor])
    if "trend_history" in sections:
        for factor, domain in TRENDS.items():
            if factors and factor not in factors:
                continue
            if domain not in domains or (domain.startswith("IQC_") and "OLED" not in factories):
                continue
            if not ids["sheet"]:
                result = {"status": "not_applicable", "reason": "sheet_required", "matches": []}
            elif not any(len(s) == 11 for s in ids["sheet"]):
                result = {"status": "not_applicable", "reason": "sheet_length", "matches": []}
            else:
                result = trend_query(factor)
                if any(len(s) != 11 for s in ids["sheet"]) and result["status"] != "unavailable":
                    result = dict(result, status="partial", reason="sheet_length")
            collect("trend_history", factor, result)
    return {"matches": list(events.values()), "coverage": coverage}
