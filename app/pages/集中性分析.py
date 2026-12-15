"""Submit-gated selection analysis on the authenticated quality trace host."""
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[2]
for path in (root, root / "src"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import streamlit as st

from app.components.page_header import render_page_header
from app.sections.quality_trace_domain.concentration.dashboard import render_report
from app.utils.app_setup import AppSetup

st.set_page_config(page_title="集中性分析", layout="wide", initial_sidebar_state="collapsed")
AppSetup.initialize_app()
render_page_header(title="集中性分析", show_product_filter=False,
                   show_data_refresh=False, show_cache_refresh=False)
render_report()
