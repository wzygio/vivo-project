"""Streamlit parse cache shared by individual reports and the matrix."""
from datetime import date
from pathlib import Path

import pandas as pd
import streamlit as st

from src.alert_domain.core.shared.results import UNAVAILABLE
from src.alert_domain.infrastructure.adapters import auxiliary
from src.alert_domain.infrastructure.adapters.auxiliary import PUBLISHED_ALERT_ROWS
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.utils.excel_tools import read_workbook_sheets

__all__ = [
    "PUBLISHED_ALERT_ROWS", "UNAVAILABLE", "clear_published_snapshot", "load_published_detail",
    "published_alert_signature", "read_published_alerts", "read_snapshot_workbook",
]


@st.cache_data(max_entries=16, ttl=ConfigLoader.get_cache_ttl_seconds(), show_spinner=False)
def _snapshot_sheets(path: str, modified: int, size: int) -> dict[str, pd.DataFrame]:
    return read_workbook_sheets(Path(path), preserve_text=True)


@st.cache_data(max_entries=16, ttl=ConfigLoader.get_cache_ttl_seconds(), show_spinner=False)
def read_snapshot_workbook(path: str, modified: int, size: int, row_key: str) -> dict[str, pd.DataFrame]:
    frames = _snapshot_sheets(path, modified, size)
    return auxiliary.project_workbook(frames, row_key)


def read_published_alerts(row_key: str, product: str, reference_date: date) -> dict:
    return auxiliary.read_published_alerts(row_key, product, reference_date, workbook=read_snapshot_workbook)


def published_alert_signature(row_key: str, product: str, reference_date: date) -> str:
    return auxiliary.published_alert_signature(row_key, product, reference_date, workbook=read_snapshot_workbook)


def load_published_detail(row_key: str, product: str, reference_date: date) -> dict:
    from app.sections.shared.alert_results import read_alert_result
    return {'kind': 'published_snapshot', 'row_key': row_key,
            **read_alert_result(row_key, product, reference_date)}


def clear_published_snapshot(row_key: str) -> None:
    path, _, _ = auxiliary.source(row_key)
    try:
        stat = path.stat()
    except FileNotFoundError:
        return
    generation = (str(path.resolve()), stat.st_mtime_ns, stat.st_size)
    _snapshot_sheets.clear(*generation)
    affected = ('ijp_aa_oos', 'ijp_hole_oos') if row_key.startswith('ijp_') else (row_key,)
    for affected_key in affected:
        read_snapshot_workbook.clear(*generation, affected_key)
