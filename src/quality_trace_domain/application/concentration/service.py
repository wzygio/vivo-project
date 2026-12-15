"""Run each visible scope independently and keep missing evidence explicit."""
from collections.abc import Callable
from datetime import date
import logging

import pandas as pd

from src.quality_trace_domain.core.concentration.analysis import analyze

LOG = logging.getLogger(__name__)


def query(products: tuple[str, ...], modules: tuple[str, ...], factories: tuple[str, ...],
          sheets: tuple[str, ...], today: date, *, read: Callable, visible: Callable,
          sigma_source: str, capability: Callable, max_groups: int = 50_000) -> dict:
    series, coverage = [], []
    group_count = 0
    for product in products:
        for module in modules:
            for factory in factories:
                scope = dict(product=product, module=module, factory=factory)
                try:
                    if not visible(product, module):
                        coverage.append(dict(scope, status="no_match", matched_sheets=0))
                        continue
                    frame, start, end = read(product, module, factory, sheets)
                    if end > today:
                        raise ValueError("Future publication")
                    matches = _matched(frame, module, sheets)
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
    return dict(input_count=len(sheets), series=series, coverage=coverage,
                complete=all(c["status"] in ("ok", "no_match") for c in coverage))


class ResultLimit(Exception):
    """Reject an oversized cohort result without returning a truncated comparison."""


def _matched(frame: pd.DataFrame, module: str, sheets: tuple[str, ...]) -> int:
    if frame.empty:
        return 0
    if module == "Q-Time":
        prefixes = set(frame.lookup)
        return sum(s[:9] in prefixes for s in sheets)
    return int(frame.lookup.nunique())
