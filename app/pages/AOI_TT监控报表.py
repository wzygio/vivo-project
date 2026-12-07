import logging
import sys
from datetime import date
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

from app.components.indicator_cache import (
    build_indicator_product_cache_signature,
    get_indicator_product_revision,
)

PRODUCT_CACHE_INDICATORS = ("aoi_tt_sheet_oos",)

from app.components.page_header import (
    extract_cached_funcs,
    render_page_header,
)
from app.sections.inline_domain.aoi_tt.aoi_tt_dashboard import (
    render_saved_aoi_tt_alerts,
    render_aoi_tt_report_interaction,
    publish_aoi_tt_report_alerts,
    get_default_aoi_tt_start_date,
)
from app.sections.inline_domain.aoi_tt.aoi_tt_export import render_aoi_tt_pdf_export
from app.sections.inline_domain.aoi_tt.aoi_tt_weekly_export import render_aoi_tt_weekly_export_interaction as render_aoi_tt_weekly_export
from app.utils.app_setup import AppSetup
from app.utils.step_labels import get_cached_step_description_map
from src.inline_domain.application.aoi_tt.aoi_tt_service import (
    AoiTtReportBuildError,
    AoiTtReportService,
    AoiTtReportViewModel,
)
from src.inline_domain.application.aoi_tt.dtos import AoiTtQueryConfig
from src.inline_domain.application.shared.decision_signature import get_scope_decision_signature
from src.inline_domain.composition import build_aoi_tt_repository, refresh_raw_measurements
from src.inline_domain.application.monitor.monitor_service import MonitorAnalysisService
from src.inline_domain.infrastructure.shared.sheet_oos_decoration_repository import (
    SheetOosDecorationReadError,
)
from src.shared_kernel.infrastructure.db_handler import DatabaseManager

AOI_TT_PAGE_CACHE_SIGNATURE = "aoi_tt_report_v4_integer_particle_quantities"


def _load_report(
    product: str, db_manager: DatabaseManager, start_date: date, end_date: date,
) -> AoiTtReportViewModel:
    query = AoiTtQueryConfig(prod_code=product, start_date=start_date.isoformat(), end_date=end_date.isoformat())
    decision_signature = get_scope_decision_signature("aoi_tt", product)
    return AoiTtReportService.get_aoi_tt_report_data(
        _data_port=build_aoi_tt_repository(db_manager, product),
        query_config_json=query.model_dump_json(),
        snapshot_signature=build_indicator_product_cache_signature(
            AOI_TT_PAGE_CACHE_SIGNATURE, product, PRODUCT_CACHE_INDICATORS,
        ),
        product_revision=get_indicator_product_revision("aoi_tt_sheet_oos", product),
        decision_signature=decision_signature,
    )


def _render_saved_page_alerts(report=None) -> None:
    render_saved_aoi_tt_alerts(
        current_product, reference_date=default_end_date, report=report,
        step_desc_map=step_desc_map,
    )


st.set_page_config(page_title="AOI_TT监控报表", layout="wide", initial_sidebar_state="collapsed")
AppSetup.initialize_app()

_, default_end_dt = MonitorAnalysisService.get_time_window()
default_end_date = default_end_dt.date()
default_start_date = get_default_aoi_tt_start_date(default_end_date)
current_product = render_page_header(
    title="AOI_TT监控报表",
    cached_funcs=extract_cached_funcs(AoiTtReportService) + [get_cached_step_description_map],
    product_cache_indicators=PRODUCT_CACHE_INDICATORS,
    product_refresh_handler=lambda product, days: refresh_raw_measurements(
        DatabaseManager(), product, MonitorAnalysisService.get_time_window()[1].date().isoformat(),
        refresh_days=days,
    ),
    stop_if_no_product=False,
)
render_aoi_tt_pdf_export(
    start_date=default_start_date, end_date=default_end_date,
    load_report=lambda product: _load_report(product, DatabaseManager(), default_start_date, default_end_date),
    load_step_desc_map=lambda: get_cached_step_description_map(DatabaseManager()),
)
if not current_product:
    st.info("如需查看主报表，请选择产品并点击「查询」。")
    st.stop()

step_desc_map = {}
try:
    db_manager = DatabaseManager()
    step_desc_map = get_cached_step_description_map(db_manager)
except Exception:
    logging.getLogger(__name__).exception("AOI_TT report setup failed")
    _render_saved_page_alerts()
    st.error("AOI_TT 报表数据加载失败，请稍后重试。")
    st.stop()

render_aoi_tt_weekly_export(
    current_product=current_product,
    start_date=default_start_date,
    end_date=default_end_date,
    db_manager=db_manager,
    step_desc_map=step_desc_map,
)

try:
    with st.spinner("正在加载 AOI TT 数据..."):
        view_model = _load_report(current_product, db_manager, default_start_date, default_end_date)
except SheetOosDecorationReadError:
    logging.getLogger(__name__).exception("AOI TT report inputs could not be read")
    st.error(
        "AOI_TT 数据读取失败，请稍后重试。"
    )
    _render_saved_page_alerts()
    st.stop()
except AoiTtReportBuildError:
    st.error("AOI TT 报表加载失败，请稍后重试或点击页头“刷新缓存”。")
    _render_saved_page_alerts()
    st.stop()
except Exception:
    logging.getLogger(__name__).exception("AOI_TT report generation failed")
    _render_saved_page_alerts()
    st.error("AOI_TT 报表加载失败，请稍后重试。")
    st.stop()

tt_details_df = view_model.tt_details_df
indicator_df = view_model.indicators_df

if tt_details_df.empty or indicator_df.empty:
    st.info("当前产品暂无可展示的 AOI TT 数据。")
    _render_saved_page_alerts(view_model)
    st.stop()

publication_failed = not publish_aoi_tt_report_alerts(
    current_product, default_end_date, view_model,
)
render_aoi_tt_report_interaction(
    view_model, product=current_product, reference_date=default_end_date,
    step_desc_map=step_desc_map, publication_failed=publication_failed,
)
