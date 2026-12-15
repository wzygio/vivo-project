import sys
import logging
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

from app.utils.admin_mode import is_admin_mode
import pandas as pd

from app.manager.session_manager import SessionManager
from app.components.page_header import render_page_header
from app.utils.app_setup import AppSetup
from app.sections.alert_domain.history.query_cache import (
    get_cached_query_window, get_cached_oos_monitor_payload, read_cached_alarm_workbook,
)
from app.sections.alert_domain.history.oos_monitor_panel import render_oos_monitor_panel
from app.sections.alert_domain.capability.cpk_monitor_dashboard import render_cpk_monitor_section
from app.sections.alert_domain.capability.cpm_monitor_dashboard import render_cpm_monitor_section
from app.sections.inline_domain.monitor.aoi_rs_monitor_dashboard import render_aoi_rs_monitor_section
from app.sections.yield_domain.all_product_board import render_all_product_yield_board
from src.alert_domain.composition import build_cpk_monitor_service, build_cpm_monitor_service
from src.inline_domain.composition import build_aoi_rs_monitor_service
from src.shared_kernel.config import ConfigLoader

from src.alert_domain.core.shared.scope import FACTORIES as MONITOR_FACTORY_OPTIONS


st.set_page_config(page_title="历史预警看板", layout="wide", initial_sidebar_state="collapsed")
AppSetup.initialize_app()
render_page_header(
    title="历史预警看板",
    show_product_filter=False,
    show_data_refresh=False,
    cached_funcs=[
        get_cached_query_window,
        get_cached_oos_monitor_payload,
        read_cached_alarm_workbook,
    ],
)

# [权限控制] 检测 URL 参数，控制管理员刷新入口与状态面板显示
is_admin = is_admin_mode(st.query_params)

# ==============================================================================
#  数据加载
# ==============================================================================
try:
    step_desc_map = {}
    start_date_str, end_date_str = get_cached_query_window(
        pd.Timestamp.today().date().isoformat()
    )
except Exception:
    logging.exception("历史预警看板初始化失败")
    st.error("页面初始化失败，请稍后重试。")
    st.stop()

# --------------------------------------------------------------------------
# 模块二：共享超规事实看板（「查询」门控）
# 页面打开不读取历史：未点击「查询」时 Expander 内只有控制台与查询
# 按钮（无 info 文案，门控语义由按钮承担）；点击后普通 rerun 保持已提交
# 状态；筛选 signature 变化静默回到未提交态；
# 页头统一清理三个看板缓存；各看板刷新数据只清理自身缓存和查询状态。
# --------------------------------------------------------------------------
render_oos_monitor_panel(
    available_products=SessionManager.AVAILABLE_PRODUCTS,
    factory_options=MONITOR_FACTORY_OPTIONS, load_payload=get_cached_oos_monitor_payload,
    start_date_str=start_date_str, end_date_str=end_date_str,
    step_desc_map=step_desc_map, is_admin=is_admin,
)

st.subheader("📊 CPK达标率趋势图")
with st.expander("CPK 筛选条件", expanded=False):
    render_cpk_monitor_section(
        build_cpk_monitor_service(),
        SessionManager.AVAILABLE_PRODUCTS,
        MONITOR_FACTORY_OPTIONS,
    )

st.subheader("📊 CPM达标率趋势图")
with st.expander("CPM 筛选条件", expanded=False):
    render_cpm_monitor_section(
        build_cpm_monitor_service(),
        SessionManager.AVAILABLE_PRODUCTS,
        MONITOR_FACTORY_OPTIONS,
    )

if is_admin:
    st.subheader("📋 AOI_RS监控看板")
    with st.expander("AOI_RS 周期密度", expanded=False):
        render_aoi_rs_monitor_section(
            build_aoi_rs_monitor_service(), ConfigLoader.get_enabled_products(),
        )

render_all_product_yield_board()
