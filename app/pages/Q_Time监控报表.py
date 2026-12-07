import sys
from pathlib import Path

current_dir = Path(__file__).resolve().parent
project_root = None
for parent in [current_dir] + list(current_dir.parents):
    if (parent / "pyproject.toml").exists():
        project_root = parent
        break
if project_root:
    root_str = str(project_root)
    src_str = str(project_root / "src")
    if root_str not in sys.path:
        sys.path.insert(0, root_str)
    if src_str not in sys.path:
        sys.path.insert(0, src_str)

import streamlit as st

from app.components.page_header import render_page_header
from app.manager.session_manager import SessionManager
from app.sections.indicator_domain.qtime.dashboard import render_qtime_dashboard, refresh_qtime_data
from app.sections.indicator_domain.qtime.chamber_dashboard import render_chamber_dashboard, refresh_chamber_data
from app.sections.indicator_domain.qtime.report_export import render_qtime_report_export
from src.indicator_domain.application.qtime.chamber_cache import get_chamber_cached_funcs
from src.indicator_domain.application.qtime.cached_monitoring import (
    get_qtime_cached_funcs,
)
from app.utils.app_setup import AppSetup
from src.indicator_domain.composition import build_qtime_service, build_chamber_qtime_service
from src.shared_kernel.infrastructure.db_handler import DatabaseManager


st.set_page_config(
    page_title="Q-Time监控报表",
    layout="wide",
    initial_sidebar_state="collapsed",
)
AppSetup.initialize_app()

active_config = SessionManager.get_active_config()
service = build_qtime_service(DatabaseManager())
render_page_header(
    title="Q-Time监控报表",
    config=active_config,
    cached_funcs=get_qtime_cached_funcs() + get_chamber_cached_funcs(),
    show_product_filter=False,
    refresh_handlers=[refresh_chamber_data],
    data_refresh_handler=lambda days: refresh_qtime_data(service, refresh_days=days),
)
# Each section owns its fragment and widget/result state. The shared header
# remains outside so explicit page-wide refreshes can invalidate both modules.
chamber_service = build_chamber_qtime_service(DatabaseManager())
render_qtime_report_export(service, chamber_service)
render_qtime_dashboard(service)
render_chamber_dashboard(chamber_service)
