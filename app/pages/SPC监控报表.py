import logging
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

from src.shared_kernel.infrastructure.indicator_cache import (
    build_indicator_product_cache_signature,
)
from app.components.page_header import (
    extract_cached_funcs,
    render_page_header,
)
from app.sections.inline_domain.spc.spc_dashboard import (
    render_saved_spc_alerts,
    SPC_REPORT_CACHE_INDICATORS as PRODUCT_CACHE_INDICATORS,
    SPC_REPORT_CACHE_SIGNATURE as SPC_PAGE_CACHE_SIGNATURE,
    get_default_spc_start_date,
    render_spc_report_interaction,
)
from app.sections.inline_domain.spc.spc_console import render_spc_console
from app.sections.inline_domain.spc.spc_export import render_spc_export_interaction as render_spc_export
from app.sections.inline_domain.spc.scroll_layout import render_spc_page_scroll_layout
from app.utils.app_setup import AppSetup
from app.utils.step_labels import get_cached_step_description_map
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.db_handler import DatabaseManager
from src.inline_domain.application.spc import service as spc_service
from src.inline_domain.application.spc.dtos import SpcQueryConfig
from src.inline_domain.application.shared.decorated_features import fetch_decorated_features
from src.inline_domain.application.shared.decision_signature import get_scope_decision_signature
from src.inline_domain.composition import (
    build_spc_repository, refresh_raw_measurements,
    build_spc_input_signature,
)
from src.inline_domain.infrastructure.shared.alert_ledger_repository import (
    AlertLedgerReadError,
)

SpcReportService = spc_service.SpcReportService
_spc_decoration_file_error = getattr(spc_service, "SpcDecorationFileError", None)
_spc_report_build_error = getattr(spc_service, "SpcReportBuildError", None)
SPC_DECORATION_FILE_ERRORS = (
    (_spc_decoration_file_error,)
    if isinstance(_spc_decoration_file_error, type)
    and issubclass(_spc_decoration_file_error, BaseException)
    else ()
)
SPC_REPORT_BUILD_ERRORS = (
    (_spc_report_build_error,)
    if isinstance(_spc_report_build_error, type)
    and issubclass(_spc_report_build_error, BaseException)
    else ()
)

def _refresh_product_measurements(product: str, refresh_days: int) -> bool:
    end_date = ConfigLoader.get_report_cutoff_policy().boundary().date()
    return refresh_raw_measurements(
        DatabaseManager(), product, end_date.isoformat(), refresh_days=refresh_days,
    )


def _render_saved_page_alerts(report=None) -> None:
    render_saved_spc_alerts(
        current_product, reference_date=default_end_dt.date(), report=report,
        step_desc_map=step_desc_map,
    )


st.set_page_config(page_title="SPC监控报表", layout="wide", initial_sidebar_state="collapsed")
render_spc_page_scroll_layout()
AppSetup.initialize_app()

current_product = render_page_header(
    title="SPC监控报表",
    cached_funcs=extract_cached_funcs(SpcReportService) + [fetch_decorated_features, get_cached_step_description_map],
    product_cache_indicators=PRODUCT_CACHE_INDICATORS,
    product_refresh_handler=_refresh_product_measurements,
    stop_if_no_product=False,
)

pdf_tab = render_spc_console(current_product)
if not current_product:
    if ConfigLoader.get_enabled_products():
        st.info("请选择产品并点击「查询」。")
    st.stop()

product_cache_signature = build_indicator_product_cache_signature(
    SPC_PAGE_CACHE_SIGNATURE,
    current_product,
    PRODUCT_CACHE_INDICATORS,
)
default_end_dt = ConfigLoader.get_report_cutoff_policy().boundary()
step_desc_map = {}
try:
    db_manager = DatabaseManager()
    step_desc_map = get_cached_step_description_map(db_manager)
except Exception:
    logging.getLogger(__name__).exception("SPC report setup failed")
    if pdf_tab is not None:
        pdf_tab.warning("报告导出暂不可用，请稍后重试。")
    _render_saved_page_alerts()
    st.error("SPC 报表数据加载失败，请稍后重试。")
    st.stop()

default_start_dt = get_default_spc_start_date(default_end_dt.date())

query_config = SpcQueryConfig(
    prod_code=current_product,
    start_date=default_start_dt.strftime("%Y-%m-%d"),
    end_date=default_end_dt.strftime("%Y-%m-%d"),
    data_type_filter="SPC",
)

if pdf_tab is not None:
    with pdf_tab:
        render_spc_export(
            start_date=default_start_dt,
            end_date=default_end_dt.date(),
            db_manager=db_manager,
            step_desc_map=step_desc_map,
            current_product=current_product,
        )

try:
    # Phase 4 门控：共享产品 revision + 两阶段决策签名进入 L2 缓存键；
    # 决策表读取失败时显式失败（不降级为空决策），由现有错误路径提示。
    product_revision = product_cache_signature
    decision_signature = get_scope_decision_signature("spc", current_product)
    spc_data_port = build_spc_repository(db_manager, current_product)
    with st.spinner("正在加载 SPC 分布数据..."):
        view_model = SpcReportService.get_spc_report_data(
            _data_port=spc_data_port,
            query_config_json=query_config.model_dump_json(),
            snapshot_signature=f"{product_cache_signature}:{build_spc_input_signature(current_product)}",
            period_sigma_source=ConfigLoader.get_spc_period_sigma_source(),
            product_revision=product_revision,
            decision_signature=decision_signature,
        )
except SPC_DECORATION_FILE_ERRORS + (AlertLedgerReadError,):
    logging.getLogger(__name__).exception("SPC report inputs could not be read")
    st.error(
        "SPC 数据读取失败，请稍后重试。"
    )
    _render_saved_page_alerts()
    st.stop()
except SPC_REPORT_BUILD_ERRORS:
    st.error("SPC 报表加载失败，请稍后重试或点击页头“刷新缓存”。")
    _render_saved_page_alerts()
    st.stop()
except Exception:
    logging.getLogger(__name__).exception("SPC report generation failed")
    _render_saved_page_alerts()
    st.error("SPC 报表加载失败，请稍后重试。")
    st.stop()

raw_measurements_df = view_model.raw_measurements_df
indicator_df = view_model.indicators_df

if raw_measurements_df.empty or indicator_df.empty:
    st.info("当前产品暂无可展示的 SPC 数据。")
    _render_saved_page_alerts(view_model)
    st.stop()

from app.utils.admin_mode import is_admin_mode
is_admin = is_admin_mode(st.query_params) or "admin-true" in st.query_params
render_spc_report_interaction(
    view_model, product=current_product, reference_date=default_end_dt.date(),
    step_desc_map=step_desc_map, is_admin=is_admin,
)
