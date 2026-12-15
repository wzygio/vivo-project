"""Stable product-scope and factory selection labels in maintained workbooks."""
from collections.abc import Iterable

from src.alert_domain.core.shared.scope import FACTORIES

ALL_SCOPES = {"SPC", "CTQ", "AOI_TT", "AOI_RS"}
ALL_FACTORIES = set(FACTORIES)


def selection_key(values: Iterable[str], all_values: set[str]) -> str:
    normalized = {str(value).strip().upper() for value in values if str(value).strip()}
    if normalized == all_values:
        return "ALL"
    return ",".join(sorted(normalized)) if normalized else "NONE"
