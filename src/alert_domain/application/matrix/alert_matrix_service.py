"""Matrix use case shared by interactive queries and scheduled warmup."""
from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
import logging
from typing import Any

from src.alert_domain.application.matrix.ports import CellCache, MatrixSnapshot
from src.alert_domain.core.matrix.registry import (
    MATRIX_ROWS, MATRIX_ROW_MAP, AlertMatrixRow, MatrixInputs, build_alert_matrix_signature,
    get_alert_matrix_week_start, matrix_cell,
)
from src.alert_domain.core.shared.results import (
    CELL_STATE_ALERT, CELL_STATE_ERROR, CELL_STATE_NO_DATA, CELL_STATE_OK, UNAVAILABLE,
)

__all__ = [
    "AlertMatrixContext", "AlertMatrixQuery", "AlertMatrixRow", "MATRIX_ROWS", "MATRIX_ROW_MAP",
    "CELL_STATE_ALERT", "CELL_STATE_ERROR", "CELL_STATE_NO_DATA", "CELL_STATE_OK",
    "build_alert_matrix_payload", "build_alert_matrix_signature", "compute_cell",
    "get_alert_matrix_week_start",
]

logger = logging.getLogger(__name__)


def _empty_result(row_key: str, product: str, reference_date: date) -> dict:
    return {"state": CELL_STATE_NO_DATA}


@dataclass
class AlertMatrixContext:
    reference_date: date
    alert_result_loader: Callable[[str, str, date], dict] = _empty_result


def build_alert_matrix_payload(
    *, products: Sequence[str], context: MatrixInputs, signature: str = "",
    cell_loader: Callable[[AlertMatrixRow, str, MatrixInputs], dict] | None = None,
) -> dict[str, Any]:
    """Build one native payload. The annotated reference week is half-open."""
    reference = context.reference_date
    product_list = list(products)
    week_end = get_alert_matrix_week_start(reference)
    week_start = week_end - timedelta(days=7)
    iso = week_start.isocalendar()

    cells: dict[tuple[str, str], dict[str, Any]] = {}
    for row in MATRIX_ROWS:
        for product in product_list:
            try:
                cell = (cell_loader(row, product, context) if cell_loader
                        else row.evaluator(product, context))
            except Exception as exc:
                logger.warning("Matrix cell failed row=%s product=%s type=%s",
                               row.row_key, product, type(exc).__name__)
                cell = matrix_cell(row.row_key, product, CELL_STATE_ERROR, UNAVAILABLE)
            cells[row.row_key, product] = cell

    return {
        "products": product_list,
        "rows": [
            {
                "row_key": row.row_key,
                "display_name": row.display_name,
                "module_group": row.module_group,
                "time_scope": row.time_scope,
                "factory_filter_supported": row.supports_factory_filter,
            }
            for row in MATRIX_ROWS
        ],
        "cells": cells,
        "signature": signature,
        "reference_date": reference.isoformat(),
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "reference_week": {
            "label": f"{iso.year}-W{iso.week:02d}",
            "start": week_start.isoformat(),
            "end": week_end.isoformat(),
        },
    }


def compute_cell(
    row_key: str, product: str, week_start: str, signature: str, revision: str,
    _loader: Callable[[], dict],
) -> dict:
    """Compute a cell on a cache miss, including the generation used to evaluate it."""
    return {
        **_loader(), "cache_signature": signature, "cache_revision": revision,
        "computed_at": datetime.now().isoformat(timespec="microseconds"),
    }


@dataclass(frozen=True)
class AlertMatrixQuery:
    signature: Callable[[str, str], str]
    revision: Callable[[str, str], str]
    report_cutoff: str
    ttl_seconds: int
    snapshot: MatrixSnapshot | None = None
    cache: CellCache = compute_cell

    def read(
        self, *, products: Sequence[str], context: MatrixInputs, reuse_snapshot: bool = True,
    ) -> dict:
        reference = context.reference_date
        week = get_alert_matrix_week_start(reference).isoformat()
        daily = self.snapshot.read(reference, self.ttl_seconds) if self.snapshot and reuse_snapshot else None
        saved = daily["cells"] if daily else {}

        def load(row: AlertMatrixRow, product: str, inputs: MatrixInputs) -> dict:
            revision = self.revision(row.row_key, product)
            signature = build_alert_matrix_signature(products=(product,), components={
                "indicator": row.row_key, "source": self.signature(row.row_key, product),
                "report_cutoff": self.report_cutoff, "revision": revision, "week": week,
                "as_of": reference.isoformat() if row.row_key == "qtime_sheet_oos" else None,
            })
            prior = saved.get((row.row_key, product))
            if prior and prior.get("cache_signature") == signature:
                return dict(prior)
            return self.cache(
                row.row_key, product, week, signature, revision,
                lambda: row.evaluator(product, inputs),
            )

        return build_alert_matrix_payload(products=products, context=context, cell_loader=load)
