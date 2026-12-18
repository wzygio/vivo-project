"""Resolve observed Sheet membership within one product, without defect selection."""

import logging
from collections.abc import Callable


def resolve_lots(product: str, lots: tuple[str, ...], lookup: Callable) -> dict[str, list[str]] | None:
    """An empty mapping is a successful read. None marks an unavailable source."""
    try:
        return lookup(product, lots)
    except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
        logging.getLogger(__name__).warning(
            "LOT_SHEETS_UNAVAILABLE product=%s cause=%s", product, type(exc).__name__
        )
        return None
