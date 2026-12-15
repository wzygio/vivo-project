"""Administrator-only multi-product RS PDF export, independent of alert sections."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import plotly.graph_objects as go
import plotly.io as pio
import pymupdf
import streamlit as st

from app.utils.admin_mode import is_admin_mode

from app.components.product_labels import get_product_label_formatter
from app.components.report_export import clear_report_export, render_report_export_actions
from app.charts.inline_domain.aoi_rs_charts import iter_aoi_rs_chart_groups
from app.charts.inline_domain.aoi_rs_pdf import AoiRsPdfReport, format_aoi_rs_pdf_figure
from app.charts.report_pdf import ReportExportError
from src.shared_kernel.infrastructure.indicator_cache import (
    build_indicator_product_cache_signature,
    get_indicator_product_revision,
)
from app.sections.inline_domain.shared.constants import INLINE_FACTORY_OPTIONS
from app.utils.step_labels import format_step_label, get_cached_step_description_map
from src.inline_domain.application.aoi_rs.aoi_rs_service import (
    AoiRsReportService,
    AoiRsReportViewModel,
)
from src.inline_domain.application.aoi_rs.dtos import AoiRsQueryConfig
from src.inline_domain.application.shared.decision_signature import (
    get_scope_decision_signature,
)
from src.inline_domain.composition import build_aoi_rs_repository
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.db_handler import DatabaseManager

EXPORT_BATCH_SIZE = 24
MAX_REPORT_BYTES = 200 * 1024 * 1024
PRODUCT_SELECTION_KEY = "aoi_rs_export_pdf_products"
FACTORY_SELECTION_KEY = "aoi_rs_export_pdf_factories_v2"
EXPORT_KEY = "aoi_rs_pdf"
EXPORT_STATUS_KEY = f"{EXPORT_KEY}_generation_status"


class AoiRsExportError(ReportExportError):
    """An export limitation with a safe, user-facing explanation."""


def _filter_factories(frame: pd.DataFrame, factories: tuple[str, ...]) -> pd.DataFrame:
    if frame.empty or "factory" not in frame.columns:
        return frame
    return frame.loc[frame["factory"].astype(str).isin(factories)].copy()


def build_aoi_rs_pdf(
    products: tuple[str, ...],
    *,
    factories: tuple[str, ...] = tuple(INLINE_FACTORY_OPTIONS),
    load_report: Callable[[str], AoiRsReportViewModel],
    start_date: date,
    end_date: date,
    step_desc_map: dict[str, str] | None = None,
) -> bytes:
    """Embed main-report charts into one PDF and clean all intermediate resources.

    Load each product once using the established application contract, then filter
    every chart input to the requested factories. Temporary PNGs never escape the
    unique export directory, which is removed on both success and failure.
    """
    if any(factory not in INLINE_FACTORY_OPTIONS for factory in factories):
        raise AoiRsExportError("所选厂别无效，请重新选择。")
    factories = factories or tuple(INLINE_FACTORY_OPTIONS)
    temp_root = ConfigLoader.get_project_root() / "output" / "tmp"
    temp_root.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(prefix="aoi_rs_export_", dir=temp_root) as temp_dir,
        pymupdf.open() as document,
    ):
        writer = AoiRsPdfReport(document, start_date, end_date)
        figures: list[go.Figure] = []
        rows: list[tuple[str, str, str]] = []
        empty_products: list[str] = []
        image_bytes = 0
        indicator_count = 0

        def flush() -> None:
            nonlocal image_bytes
            if not figures:
                return
            paths = [Path(temp_dir) / f"{index}.png" for index in range(len(figures))]
            pio.write_images(
                fig=figures,
                file=paths,
                format="png",
                width=600,
                height=460,
                scale=2,
            )
            image_bytes += sum(path.stat().st_size for path in paths)
            if image_bytes > MAX_REPORT_BYTES:
                raise AoiRsExportError("报告过大，请减少导出产品或厂别后重试。")
            for index, (product, factory, title) in enumerate(rows):
                writer.append_indicator(
                    product=product,
                    factory=factory,
                    title=title,
                    images=paths[index * 3 : index * 3 + 3],
                )
            # Images are embedded before removing the owned temporary files.
            for path in paths:
                path.unlink()
            figures.clear()
            rows.clear()

        for product in dict.fromkeys(products):
            report = load_report(product)
            frames = {
                name: _filter_factories(getattr(report, name), factories)
                for name in (
                    "rs_details_df",
                    "pass_through_df",
                    "spec_df",
                    "indicators_df",
                    "lot_points_df",
                    "sheet_points_df",
                )
            }
            count = 0
            for group in iter_aoi_rs_chart_groups(**frames, end_date=end_date):
                for slot, source in group.figures:
                    figures.append(format_aoi_rs_pdf_figure(source, slot))
                rows.append(
                    (
                        product,
                        group.factory,
                        f"{group.code_name} | 站点 {format_step_label(group.step_id, step_desc_map)}",
                    )
                )
                count += 1
                if len(figures) >= EXPORT_BATCH_SIZE:
                    flush()
            indicator_count += count
            if not count:
                empty_products.append(product)
        flush()
        if not indicator_count:
            raise AoiRsExportError("所选产品和厂别暂无可导出的 RS 数据。")
        writer.append_empty_products(empty_products, factories)
        result = writer.to_bytes()
        if len(result) > MAX_REPORT_BYTES:
            raise AoiRsExportError("报告过大，请减少导出产品或厂别后重试。")
    return result


def render_aoi_rs_export(
    *,
    current_product: str | None = None,
    start_date: date,
    end_date: date,
    db_manager: DatabaseManager | None = None,
    db_manager_factory: Callable[[], DatabaseManager] | None = None,
    step_desc_map: dict[str, str] | None = None,
) -> None:
    """Render only for the repository's explicit administrator display mode."""
    if not is_admin_mode(st.query_params):
        clear_report_export(EXPORT_KEY)
        return
    enabled = ConfigLoader.get_enabled_products()
    if not enabled:
        clear_report_export(EXPORT_KEY)
        return
    if PRODUCT_SELECTION_KEY in st.session_state:
        previous = st.session_state[PRODUCT_SELECTION_KEY]
        retained = [product for product in previous if product in enabled]
        if retained != previous:
            st.session_state[PRODUCT_SELECTION_KEY] = retained
    else:
        st.session_state[PRODUCT_SELECTION_KEY] = list(enabled)
    if FACTORY_SELECTION_KEY not in st.session_state:
        st.session_state[FACTORY_SELECTION_KEY] = ["ARRAY"]
    else:
        previous_factories = st.session_state[FACTORY_SELECTION_KEY]
        retained_factories = [
            item for item in previous_factories if item in INLINE_FACTORY_OPTIONS
        ]
        if retained_factories != previous_factories:
            st.session_state[FACTORY_SELECTION_KEY] = retained_factories

    with st.expander("RS 报告导出", expanded=False):
        selected = st.multiselect(
            "导出产品",
            format_func=get_product_label_formatter(),
            options=enabled,
            key=PRODUCT_SELECTION_KEY,
            help="留空时导出全部已启用产品。",
        )
        products = tuple(
            product for product in enabled if not selected or product in selected
        )
        selected_factories = st.multiselect(
            "导出厂别",
            options=INLINE_FACTORY_OPTIONS,
            key=FACTORY_SELECTION_KEY,
            help="留空时导出全部厂别。",
        )
        factories = tuple(
            factory
            for factory in INLINE_FACTORY_OPTIONS
            if not selected_factories or factory in selected_factories
        )
        st.caption(
            f"待导出 {len(products)} 款产品，厂别：{'、'.join(factories)}。"
            "导出所选范围的主报表，不含预警区，不受下方查询筛选影响。"
            "PDF 内每个指标一行三图（月周天、By Lot、By Sheet），可独立打开；"
            "点击生成报告后，再点击下载按钮保存；临时图片会自动清理。"
        )

        def load_report(product: str, *, manager: DatabaseManager) -> AoiRsReportViewModel:
            if product not in ConfigLoader.get_enabled_products():
                raise AoiRsExportError("导出产品范围已变化，请刷新页面后重试。")
            query = AoiRsQueryConfig(
                prod_code=product, start_date=start_date.isoformat(), end_date=end_date.isoformat(),
            )
            return AoiRsReportService.get_aoi_rs_report_data(
                _data_port=build_aoi_rs_repository(manager, product),
                query_config_json=query.model_dump_json(),
                snapshot_signature=build_indicator_product_cache_signature(
                    "aoi_rs_report_v1", product, ("aoi_rs_oos",),
                ),
                product_revision=get_indicator_product_revision("aoi_rs_oos", product),
                decision_signature=get_scope_decision_signature("aoi_rs", product),
            )

        def build() -> bytes:
            manager = db_manager_factory() if db_manager_factory else db_manager
            descriptions = step_desc_map
            if descriptions is None and db_manager_factory:
                descriptions = get_cached_step_description_map(manager)
            return build_aoi_rs_pdf(
                products, factories=factories, load_report=lambda product: load_report(product, manager=manager),
                start_date=start_date, end_date=end_date, step_desc_map=descriptions,
            )

        render_report_export_actions(
            key=EXPORT_KEY, selection=tuple(enabled), filename=f"AOI_RS_{start_date}_{end_date}.pdf",
            build=build, changed_selection_message="产品范围已变化，请重新生成报告。",
            scope_label=f"已生成报告：{'、'.join(products)}；厂别：{'、'.join(factories)}；"
                        f"期间：{start_date} ~ {end_date}。",
        )


@st.fragment
def render_aoi_rs_export_interaction(
    *, start_date: date, end_date: date, db_manager_factory: Callable[[], DatabaseManager],
) -> None:
    """Isolate export controls from unrelated report loading and other exports."""
    render_aoi_rs_export(
        start_date=start_date, end_date=end_date, db_manager_factory=db_manager_factory,
    )
