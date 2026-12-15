"""Contracts for process-local cell caching and cross-process snapshots."""
from collections.abc import Callable
from datetime import date
from typing import Protocol


class MatrixSnapshot(Protocol):
    def read(self, day: date, ttl_seconds: int) -> dict | None: ...
    def write(self, payload: dict) -> None: ...


class CellCache(Protocol):
    def __call__(
        self, row_key: str, product: str, week_start: str, signature: str, revision: str,
        _loader: Callable[[], dict],
    ) -> dict: ...
