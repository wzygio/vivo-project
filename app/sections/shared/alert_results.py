"""Single Streamlit selection cache for published report and matrix results."""
from collections.abc import Callable
from datetime import date

import streamlit as st

from app.sections.shared import published_alert_snapshots as snapshots
from src.alert_domain.composition import build_published_alert_query
from src.alert_domain.infrastructure.adapters.published import CAPABILITY_ROWS, INLINE_OOS_ROWS
from src.shared_kernel.config import ConfigLoader

__all__ = ["CAPABILITY_ROWS", "INLINE_OOS_ROWS", "alert_result_signature", "read_alert_result"]


@st.cache_data(ttl=ConfigLoader.get_cache_ttl_seconds(), max_entries=512, show_spinner=False)
def _cached_alert_result(
    row_key: str, product: str, reference_date: str, signature: str, revision: str,
    selection: dict, _loader: Callable[[], dict],
) -> dict:
    return _loader()


def _display_query():
    return build_published_alert_query(cache=_cached_alert_result, workbook=snapshots.read_snapshot_workbook)


def alert_result_signature(row_key: str, product: str, reference_date: date, **selection) -> str:
    return _display_query().signature(row_key, product, reference_date, **selection)


def read_alert_result(row_key: str, product: str, reference_date: date, **selection) -> dict:
    return _display_query().read(row_key, product, reference_date, **selection)
