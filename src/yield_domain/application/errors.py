"""Stable failures at the Yield source boundary; no driver messages escape."""


class YieldSourceReadError(RuntimeError):
    """The requested source window could not be read completely."""

    def __init__(self) -> None:
        super().__init__("YIELD_SOURCE_UNAVAILABLE")


class YieldWarningSheetMissing(RuntimeError):
    """The product warning sheet is absent or contains no limits."""

    code = "YIELD_LOT_WARNING_SHEET_MISSING"
