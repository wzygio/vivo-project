"""Select previously published results, independently of optional chart inputs."""
from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import date
import logging

from src.alert_domain.application.shared.ports import PublishedResults, SelectionCache
from src.alert_domain.core.shared.results import UNAVAILABLE, alert_result, combine_product_results

logger = logging.getLogger(__name__)


class PublishedAlertQuery:
    def __init__(
        self, source: PublishedResults, *, enabled_products: Callable[[], Iterable[str]],
        revision: Callable[[str, str], str], cache: SelectionCache | None = None,
    ) -> None:
        self._source = source
        self._enabled_products = enabled_products
        self._revision = revision
        self._cache = cache

    def signature(self, row_key: str, product: str, reference_date: date, **selection) -> str:
        return self._source.signature(row_key, product, reference_date, **selection)

    def read(self, row_key: str, product: str, reference_date: date, **selection) -> dict:
        """Parts cover a whole factory. Other blank selections combine enabled products."""
        try:
            if not product and row_key != "parts_oos":
                return combine_product_results([
                    self.read(row_key, item, reference_date, **selection)
                    for item in self._enabled_products()
                ])

            def load() -> dict:
                return self._source.read(row_key, product, reference_date, **selection)

            if self._cache is None:
                return load()
            signature = self.signature(row_key, product, reference_date, **selection)
            revision = self._revision(row_key, product) if product else "0"
            return self._cache(
                row_key, product, reference_date.isoformat(), signature, revision, selection, load,
            )
        except Exception as exc:
            logger.warning("Published alert read failed row=%s product=%s type=%s",
                           row_key, product, type(exc).__name__)
            return alert_result("error", message=UNAVAILABLE)
