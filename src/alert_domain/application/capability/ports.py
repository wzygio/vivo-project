"""Read normalized source decisions and weekly monitored SPC project identities."""
from __future__ import annotations

from collections.abc import Iterable
from typing import Protocol

import pandas as pd

from src.shared_kernel.core.report_periods import PeriodExclusion


class CpkSummaryReader(Protocol):
    def read(self) -> pd.DataFrame: ...

    def refresh_projects(
        self, weekly_rows: pd.DataFrame, ledger: pd.DataFrame, *, as_of: pd.Timestamp,
    ) -> pd.DataFrame: ...

    def refresh_latest(
        self, detail: pd.DataFrame, *, products: Iterable[str],
        factories: Iterable[str], factory_key: str, as_of: pd.Timestamp,
        date_exclusion: PeriodExclusion | None = None,
    ) -> tuple[pd.DataFrame, pd.DataFrame]: ...


class CpkLatestReader(Protocol):
    def read_product(self, product: str) -> pd.DataFrame | None: ...


class CapabilityWeeklySource(Protocol):
    def read_weekly_projects(
        self, product: str, weeks: Iterable[str], *, metric: str, as_of: pd.Timestamp,
    ) -> pd.DataFrame: ...
