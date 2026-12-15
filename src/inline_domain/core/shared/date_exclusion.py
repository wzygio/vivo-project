"""Inline names for calendar exclusions shared with historical aggregate readers.

Point and fact filtering stays in infrastructure/shared/date_exclusion.py.
"""
from src.shared_kernel.core.report_periods import (
    PeriodExclusion as InlineDateExclusion,
    exclude_period_records as exclude_inline_period_records,
)

__all__ = ["InlineDateExclusion", "exclude_inline_period_records"]
