"""Native Streamlit caches for the submitted historical alarm query."""
import pandas as pd
import streamlit as st

from src.alert_domain.composition import build_oos_monitor_service
from src.alert_domain.core.history.period_summary import history_query_window
from src.inline_domain.infrastructure.monitor.excel_alarm_store import read_cached_alarm_workbook
from src.shared_kernel.config import ConfigLoader

__all__ = ["get_cached_query_window", "get_cached_oos_monitor_payload", "read_cached_alarm_workbook"]


@st.cache_data(show_spinner=False, ttl=ConfigLoader.get_cache_ttl_seconds())
def get_cached_query_window(current_date: str) -> tuple[str, str]:
    """Include the whole current ISO week; the date key advances after midnight."""
    return history_query_window(current_date)


@st.cache_data(show_spinner=False, ttl=ConfigLoader.get_cache_ttl_seconds(), max_entries=16)
def get_cached_oos_monitor_payload(
    products: tuple[str, ...],
    scopes: tuple[str, ...],
    factories: tuple[str, ...],
    start_date: str,
    end_date: str,
    source_signature: str,
    summary_workbook_signature: str,
    period_layout_version: str = "year-quarter-3month-4week-v1",
) -> dict[str, pd.DataFrame]:
    del source_signature, summary_workbook_signature, period_layout_version
    view = build_oos_monitor_service().build_dashboard(
        products=products,
        scopes=scopes,
        factories=factories,
        start_date=start_date,
        end_date=end_date,
    )
    return {
        "detail_df": view.detail_df,
        "summary_df": view.summary_df,
        "trend_df": view.trend_df,
        "station_df": view.station_df,
        "refresh_status_df": view.refresh_status_df,
        "period_summary_df": view.period_summary_df,
    }
