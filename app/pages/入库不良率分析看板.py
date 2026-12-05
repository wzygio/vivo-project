from app.sections.yield_domain.data_health import render_yield_data_health
import streamlit as st

from app.utils.admin_mode import is_admin_mode
import pandas as pd
import numpy as np
import logging
from functools import partial

# ==============================================================================
#  配置与初始化
# ==============================================================================
from src.shared_kernel.config import ConfigLoader
from app.sections.yield_domain.resource_config import refresh_yield_product
from app.utils.app_setup import AppSetup

from yield_domain.application.yield_service import YieldAnalysisService
from src.shared_kernel.infrastructure.db_handler import DatabaseManager

# 引入图表组件
from app.components.page_header import (
    extract_cached_funcs,
    render_page_header,
)
from app.components.indicator_cache import build_indicator_product_cache_signature
from src.yield_domain.application.alert_publication import generate_yield_alert_publications
from src.yield_domain.composition import build_yield_alert_results
from app.components.file_uploader import render_yield_config_uploader_interaction as render_yield_config_uploader
from app.charts.yield_domain.mwd_chart import (
    prepare_union_data_for_filter
)
# [新增引入区块渲染组件]
from app.sections.yield_domain.yield_dashboard import (
    render_macro_trend_fragment as render_macro_trend_section,
    render_alert_code_expanders,
)
from app.sections.yield_domain.resource_config import get_dashboard_resource_config, get_code_monthly_rate_threshold
from app.sections.yield_domain.group_trend_data import (
    YIELD_SNAPSHOT_SIGNATURE_BASE, YIELD_SOURCE_INDICATOR, build_yield_source_signature,
)
from app.sections.yield_domain.lazy_details import load_report_details
from app.sections.yield_domain.chart_data import build_chart_data_signature
from src.yield_domain.application.report_cache import YieldSourceGenerationChanged
from app.sections.yield_domain.code_analysis import render_code_analysis_section
from app.sections.yield_domain.published_alert_center import render_saved_yield_alerts
from app.sections.yield_domain.weekly_export import render_yield_weekly_export

st.set_page_config(layout="wide", initial_sidebar_state="collapsed")
AppSetup.initialize_app()

YIELD_DASHBOARD_CACHE_SIGNATURE = YIELD_SNAPSHOT_SIGNATURE_BASE

current_product = render_page_header(
    title="📊 入库不良率分析看板",
    cached_funcs=extract_cached_funcs(YieldAnalysisService),
    product_cache_indicators=("yield_trend_fluctuation", "yield_lot_oos", "yield_sheet_oos", YIELD_SOURCE_INDICATOR),
    product_refresh_handler=refresh_yield_product,
)

active_config = ConfigLoader.load_config(current_product)
product_dir = ConfigLoader.get_domain_resource_dir("yield_domain") / current_product
source_signature = build_yield_source_signature(active_config.data_source.product_code)
product_cache_signature = build_indicator_product_cache_signature(
    YIELD_DASHBOARD_CACHE_SIGNATURE,
    active_config.data_source.product_code,
    ("yield_trend_fluctuation",),
)
lot_cache_signature = build_indicator_product_cache_signature(
    YIELD_DASHBOARD_CACHE_SIGNATURE, active_config.data_source.product_code,
    ("yield_lot_oos",),
)
sheet_cache_signature = build_indicator_product_cache_signature(
    YIELD_DASHBOARD_CACHE_SIGNATURE, active_config.data_source.product_code,
    ("yield_sheet_oos",),
)

# 依赖注入：初始化数据库连接
db_manager = DatabaseManager()

# [Refactor] 4. 渲染 Yield 配置文件上传组件
if is_admin_mode(st.query_params):
    render_yield_config_uploader(active_config, product_dir)
try:
    active_config = get_dashboard_resource_config(active_config, source_signature)
    # Resource edits follow the original explicit-refresh policy.
    yield_cache_context = YieldAnalysisService.build_cache_context(
        active_config,
        product_dir,
        resource_revision=source_signature,
    )
except Exception:
    logging.exception("Yield report inputs could not be prepared")
    render_saved_yield_alerts(active_config.data_source.product_code, pd.Timestamp.today().date())
    st.error("Yield 报表配置或资源读取失败，请稍后重试。")
    st.stop()

# ==============================================================================
#  数据加载
# ==============================================================================
# Publish prepared alerts before any Sheet/Mapping or chart-only gates.
try:
    with st.spinner("正在加载预警分析数据..."):
        alert_generation = generate_yield_alert_publications(
            analysis=YieldAnalysisService,
            publisher=build_yield_alert_results(),
            config=active_config,
            product_dir=product_dir,
            cache_context=yield_cache_context,
            trend_signature=product_cache_signature,
            lot_signature=lot_cache_signature,
            db_manager=db_manager,
            source_signature=source_signature,
        )
except YieldSourceGenerationChanged:
    st.rerun()
except Exception:
    logging.exception("Yield alert results could not be updated")
    render_saved_yield_alerts(active_config.data_source.product_code, pd.Timestamp.today().date())
    st.error("Yield 预警结果暂时无法更新，请稍后重试。")
    st.stop()
mwd_group_data = alert_generation["mwd_group_data"]
mwd_code_data = alert_generation["mwd_code_data"]
lot_data = alert_generation["lot_data"]
warning_lines = alert_generation["warning_lines"]
displayed_health = []
for health in alert_generation["health"].values():
    if health not in displayed_health:
        render_yield_data_health(health)
        displayed_health.append(health)
if alert_generation["publication_errors"]:
    st.warning("预警结果保存失败，请稍后重试。")
# Saved results are independent of Sheet/Mapping, chart settings and report gates.
saved_alerts = render_saved_yield_alerts(
    active_config.data_source.product_code,
    pd.Timestamp(yield_cache_context['analysis_end_date']).date(),
)
render_yield_weekly_export(db_manager=db_manager)
if alert_generation["errors"]:
    st.error("Yield 报表数据加载失败，请稍后重试。")
    st.stop()

try:
    code_rate_threshold = get_code_monthly_rate_threshold()
except (ValueError, TypeError, AttributeError):
    logging.exception("Invalid Yield code image threshold configuration")
    st.error("图像筛选设置不可用，请检查报表设置后重试。")
    st.stop()

# 宏观图与结构化预警不依赖 Sheet／Mapping 是否可加载。
if not mwd_group_data or not mwd_code_data:
    st.info("该产品暂无足够数据进行分析，请检查数据源或稍后再试。")
    st.stop()

st.subheader("1️⃣ 入库不良率分析 (Group Level)")
render_macro_trend_section(mwd_group_data)

# 仅在用户请求缺陷详情时调用；保存同版配置与输入，不重新生成预警。
report_generation = alert_generation.get('source_signature') or source_signature
detail_loader = partial(
    load_report_details, active_config, product_dir, source_signature=report_generation,
    cache_context=yield_cache_context, db_manager=db_manager,
    expected_health=alert_generation['health'].get('trend'),
)
data_signature = build_chart_data_signature(
    report_generation, product_cache_signature, lot_cache_signature, sheet_cache_signature,
    yield_cache_context, mwd_group_data, mwd_code_data, lot_data,
)

render_alert_code_expanders(
    trend_records=saved_alerts['trend_records'],
    lot_oos_records=saved_alerts['lot_records'],
    warning_lines=warning_lines,
    mwd_code_data=mwd_code_data,
    lot_data=lot_data,
    sheet_data=None,
    mapping_data=None,
    hotspot_scripts=active_config.processing.get('mapping_hotspot_script', []),
    product_code=active_config.data_source.product_code,
    mapping_layout=active_config.processing.get('mapping_layout'),
    data_signature=data_signature,
    rate_threshold=code_rate_threshold,
    detail_loader=detail_loader,
)

st.divider()
# 月均门槛要求 Code 必须有月度趋势；Mapping 独有的候选不满足此门槛，
# 因此先以趋势／Lot 建立相同的可选 Code 集，无需为筛选加载 Mapping。
master_df = prepare_union_data_for_filter(mwd_code_data, lot_data, None)
render_code_analysis_section(
    master_df,
    rate_threshold=code_rate_threshold,
    warning_lines=warning_lines,
    mwd_code_data=mwd_code_data,
    lot_data=lot_data,
    sheet_data=None,
    mapping_data=None,
    hotspot_scripts=active_config.processing.get('mapping_hotspot_script', []),
    product_code=active_config.data_source.product_code,
    mapping_layout=active_config.processing.get('mapping_layout'),
    detail_loader=detail_loader,
    data_signature=data_signature,
    report_period=(
        pd.Timestamp(yield_cache_context["analysis_start_date"]).date(),
        pd.Timestamp(yield_cache_context["analysis_end_date"]).date(),
    ),
)
