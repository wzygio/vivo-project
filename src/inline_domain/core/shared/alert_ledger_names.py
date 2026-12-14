"""Inline ledger identifiers. Full paths belong to the resource registry."""

INLINE_SCOPES = ("spc", "ctq", "aoi_tt", "aoi_rs")


def ledger_key(scope: str, alarm_type: str) -> str:
    """The decision default and the resource share the same scope/event prefix."""
    return f"{scope.strip().lower()}_{alarm_type.strip().lower()}"


SCOPE_RESOURCE_KEYS = {
    scope: {event: f"{ledger_key(scope, event)}_decoration" for event in ("oos", "ooc")}
    for scope in INLINE_SCOPES
}
OOS_WORKBOOK_NAMES = {scope: f"{keys['oos']}.xlsx" for scope, keys in SCOPE_RESOURCE_KEYS.items()}
OOC_WORKBOOK_NAMES = {scope: f"{keys['ooc']}.xlsx" for scope, keys in SCOPE_RESOURCE_KEYS.items()}
