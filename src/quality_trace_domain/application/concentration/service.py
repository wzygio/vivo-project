"""Run each visible scope independently and keep missing evidence explicit."""
from collections.abc import Callable
from datetime import date
import logging

import pandas as pd

from src.quality_trace_domain.application.lot_sheets import resolve_lots
from src.quality_trace_domain.core.concentration.analysis import analyze

LOG = logging.getLogger(__name__)


def query(products: tuple[str, ...], modules: tuple[str, ...], factories: tuple[str, ...],
          sheets: tuple[str, ...], today: date, *, read: Callable, visible: Callable,
          sigma_source: str, capability: Callable, max_groups: int = 50_000,
          lots: tuple[str, ...] = (), lookup_sheets: Callable | None = None) -> dict:
    if lots and (sheets or lookup_sheets is None):
        raise ValueError("Invalid Lot selection")
    series, coverage = [], []
    resolved = set()
    counts = {}
    group_count = 0
    for product in products:
        selected = sheets
        for module in modules:
            for factory in factories:
                scope = dict(product=product, module=module, factory=factory)
                try:
                    if not visible(product, module):
                        coverage.append(dict(scope, status="no_match", matched_sheets=0))
                        continue
                    if lots and product not in counts:
                        mapping = resolve_lots(product, lots, lookup_sheets)
                        resolved.update(mapping or {})
                        selected = tuple(dict.fromkeys(s for batch in (mapping or {}).values() for s in batch))
                        counts[product] = len(selected) if mapping is not None else None
                    if not selected:
                        status = "unavailable" if counts[product] is None else "no_match"
                        coverage.append(dict(scope, status=status, matched_sheets=0))
                        continue
                    frame, start, end = read(product, module, factory, selected)
                    if end > today:
                        raise ValueError("Future publication")
                    matches = _matched(frame, module, selected)
                    chambers = (frame.loc[frame.chamber.notna(), "carrier"].nunique()
                                if module == "SPC" and not frame.empty else 0)
                    rows = []
                    partial = end < today
                    for item in analyze(frame, module, factory, sigma_source, capability):
                        group_count += len(item["groups"])
                        if group_count > max_groups:
                            raise ResultLimit()
                        if module != "SPC" and any(g["value"] is None for g in item["groups"]):
                            partial = True
                        rows.append(dict(scope, **item))
                except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError) as exc:
                    LOG.warning("CONCENTRATION_UNAVAILABLE scope=%s cause=%s", scope, type(exc).__name__)
                    coverage.append(dict(scope, status="unavailable", matched_sheets=0))
                    continue
                series.extend(rows)
                status = "partial" if partial else ("ok" if rows else "no_match")
                coverage.append(dict(scope, status=status, start=start, end=end,
                                     matched_sheets=matches, chamber_count=chambers))
    if not coverage or all(c["status"] == "unavailable" for c in coverage):
        raise ValueError("No usable publication")
    series.sort(key=lambda item: not any(g["decision"] == "concentrated" for g in item["groups"]))
    result = dict(input_count=len(lots or sheets), series=series, coverage=coverage,
                  complete=all(c["status"] in ("ok", "no_match") for c in coverage))
    if lots:
        result["lot_summary"] = dict(resolved_lots=len(resolved),
                                     sheets_by_product={p: counts.get(p, 0) for p in products})
        result["complete"] = result["complete"] and len(resolved) == len(lots)
    return result


class ResultLimit(Exception):
    """Reject an oversized cohort result without returning a truncated comparison."""


def _matched(frame: pd.DataFrame, module: str, sheets: tuple[str, ...]) -> int:
    if frame.empty:
        return 0
    if module == "Q-Time":
        prefixes = set(frame.lookup)
        return sum(s[:9] in prefixes for s in sheets)
    return int(frame.lookup.nunique())
