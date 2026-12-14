"""Read-only cross-domain orchestration over authorized, explicit ID batches."""

import logging

from src.quality_trace_domain.application.history.id_history import FACTORS
from src.quality_trace_domain.core.history.events import public_event
from src.shared_kernel.infrastructure.api_workbook_cache import WorkbookVersionError

LOG = logging.getLogger(__name__)
TRENDS = {
    "SPC-CPK": "SPC",
    "SPC-CPM": "SPC",
    "AOI_TT-TREND": "AOI_TT",
    "AOI_RS-TREND": "AOI_RS",
    "IQC-LIFETIME": "IQC_LIFETIME",
    "IQC-MATERIAL": "IQC_MATERIAL",
}


def _trend(read, factor):
    for attempt in range(2):
        try:
            return read(factor)
        except WorkbookVersionError:
            if attempt:
                return {"status": "unavailable", "reason": "source_changed", "matches": []}
        except (ValueError, TypeError, OSError, KeyError, OverflowError) as exc:
            LOG.warning("TRACE_SOURCE_UNAVAILABLE factor=%s cause=%s", factor, type(exc).__name__)
            return {"status": "unavailable", "reason": "result_unavailable", "matches": []}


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
                result = _trend(trend_query, factor)
                if any(len(s) != 11 for s in ids["sheet"]) and result["status"] != "unavailable":
                    result = dict(result, status="partial", reason="sheet_length")
            collect("trend_history", factor, result)
    return {"matches": list(events.values()), "coverage": coverage}
