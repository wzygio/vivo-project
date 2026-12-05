"""Load and validate a coherent point-test report without database access."""

import pandas as pd

from src.indicator_domain.application.point_test.ports import PointTestSource
from src.indicator_domain.core.point_test.report import parse_report


class PointTestReportService:
    def __init__(self, source: PointTestSource, *, work_order_types: tuple[str, ...] | None = None) -> None:
        self._source = source
        self._work_order_types = work_order_types

    def read_report(self) -> dict[str, dict[str, pd.DataFrame]]:
        report = parse_report(self._source.read_sheets())
        if self._work_order_types is None:
            return report
        return {product: _filter_work_orders(pair, self._work_order_types) for product, pair in report.items()}


def _filter_work_orders(
    pair: dict[str, pd.DataFrame], work_order_types: tuple[str, ...],
) -> dict[str, pd.DataFrame]:
    detail, summary = pair["detail"], pair["summary"]
    if "WORKORDER_TYPE" not in detail:
        return pair

    allowed = detail["WORKORDER_TYPE"].astype("string").str.strip().isin(work_order_types)
    eligible = detail.loc[allowed].reset_index(drop=True)
    # A maintained summary covers the whole Sheet, including any disallowed rows.
    allowed_sheets = eligible.loc[~eligible["SHEET_ID"].isin(detail.loc[~allowed, "SHEET_ID"]), "SHEET_ID"]
    return {
        "detail": eligible,
        "summary": summary.loc[summary["SHEET_ID"].isin(allowed_sheets)].reset_index(drop=True),
    }
