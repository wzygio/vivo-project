"""Legacy current-period summary over an injected producer of SPC detail."""
from __future__ import annotations

from collections.abc import Iterable
from typing import Protocol

import pandas as pd

from src.alert_domain.application.capability.views import CpkMonitorViewModel
from src.alert_domain.core.capability.cpk_summary import (
    CPK_SUMMARY_COLUMNS, build_cpk_summary_from_records, build_current_cpk_records,
)
from src.alert_domain.core.shared.selection import ALL_FACTORIES, selection_key
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.core.capability_facts import CPK_DETAIL_COLUMNS
from src.shared_kernel.core.report_periods import exclude_period_records


class CurrentDetailSource(Protocol):
    def read_detail(
        self, products: tuple[str, ...], factories: tuple[str, ...], as_of: pd.Timestamp,
    ) -> pd.DataFrame: ...


class CpkWorkbookStore(Protocol):
    def source_signature(self) -> str: ...

    def upsert_current_periods(
        self, rows: pd.DataFrame, *, as_of: pd.Timestamp
    ) -> pd.DataFrame: ...


class CpkMonitorService:
    def __init__(self, source: CurrentDetailSource, store: CpkWorkbookStore, *, threshold: float) -> None:
        self._source = source
        self._store = store
        self._threshold = threshold

    def build_dashboard(
        self, *, products: Iterable[str], factories: Iterable[str],
        end_date: object | None = None,
    ) -> CpkMonitorViewModel:
        selected_products = tuple(sorted(set(products)))
        selected_factories = tuple(sorted(set(factories)))
        as_of = pd.Timestamp(end_date if end_date is not None else pd.Timestamp.today()).normalize()
        if not selected_products or not selected_factories:
            return CpkMonitorViewModel(
                build_cpk_summary_from_records(pd.DataFrame(columns=CPK_SUMMARY_COLUMNS), end_date=as_of),
                pd.DataFrame(columns=[*CPK_DETAIL_COLUMNS, "status"]),
            )
        date_exclusion = ConfigLoader.get_inline_data_exclusion()
        detail = self._source.read_detail(selected_products, selected_factories, as_of)
        factory_key = selection_key(selected_factories, ALL_FACTORIES)
        rows = build_current_cpk_records(
            detail, threshold=self._threshold, products=selected_products,
            factory_key=factory_key, end_date=as_of,
        )
        rows = exclude_period_records(
            rows, date_exclusion, as_of=as_of,
            factory_column="厂别", period_type_column="周期类型", period_label_column="时间标签",
        )
        persisted = self._store.upsert_current_periods(rows, as_of=as_of)
        selected = persisted[persisted["产品"].isin(selected_products)
                             & persisted["监控类型"].eq("SPC")
                             & persisted["厂别"].eq(factory_key)]
        selected = exclude_period_records(
            selected, date_exclusion, as_of=as_of,
            factory_column="厂别", period_type_column="周期类型", period_label_column="时间标签",
        )
        return CpkMonitorViewModel(
            build_cpk_summary_from_records(selected, end_date=as_of, expected_products=selected_products),
            detail.copy(),
        )
