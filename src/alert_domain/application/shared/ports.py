"""Boundary between selection, published data and optional process caches."""
from __future__ import annotations

from collections.abc import Callable
from datetime import date
from typing import Protocol

from src.alert_domain.core.shared.events import PublicEventFilter


class PublishedResults(Protocol):
    def signature(self, row_key: str, product: str, reference_date: date, **selection) -> str: ...

    def read(self, row_key: str, product: str, reference_date: date, **selection) -> dict: ...


class SelectionCache(Protocol):
    def __call__(
        self, row_key: str, product: str, reference_date: str, signature: str,
        revision: str, selection: dict, _loader: Callable[[], dict],
    ) -> dict: ...


class PublicEventSource(Protocol):
    def __call__(
        self, query: PublicEventFilter, day: date, factories: tuple[str, ...],
    ) -> dict: ...


class EventMetadata(Protocol):
    def enrich(
        self, domain: str, product: str, entity_id: str, parameter: str,
        factory: str, step_id: str | None,
    ) -> dict[str, str | None]: ...
