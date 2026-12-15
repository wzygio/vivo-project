"""Independent administrator AOI TT PDF export for selected products and factories."""

from collections.abc import Callable, Iterator, Sequence
from datetime import date

import streamlit as st

from app.charts.report_pdf import ReportChartRow, ReportExportError, build_chart_report_pdf
from src.shared_kernel.infrastructure.indicator_cache import get_indicator_product_revision
from app.components.product_labels import get_product_label_formatter
from app.components.report_export import clear_report_export, render_report_export_actions
from app.sections.inline_domain.aoi_tt.aoi_tt_dashboard import iter_aoi_tt_pdf_rows
from app.sections.inline_domain.shared.constants import INLINE_FACTORY_OPTIONS
from app.utils.admin_mode import is_admin_mode
from src.inline_domain.application.aoi_tt.aoi_tt_service import AoiTtReportViewModel
from src.inline_domain.core.aoi_tt.aoi_tt_calculator import PARTICLE_SIZE_OPTIONS
from src.shared_kernel.config import ConfigLoader

EXPORT_KEY = "aoi_tt_report_pdf"
PRODUCT_SELECTION_KEY = "aoi_tt_report_pdf_products"
FACTORY_SELECTION_KEY = "aoi_tt_report_pdf_factories"
PARTICLE_SELECTION_KEY = "aoi_tt_report_pdf_particle_sizes"


def _select_export_scope(
    label: str, *, key: str, options: Sequence[str], default: Sequence[str], **kwargs,
) -> tuple[str, ...]:
    if key not in st.session_state:
        st.session_state[key] = list(default)
    else:
        previous = st.session_state[key]
        retained = [value for value in previous if value in options]
        if retained != previous:
            st.session_state[key] = retained
    selected = st.multiselect(label, options, key=key, **kwargs)
    return tuple(value for value in options if not selected or value in selected)


def _iter_report_rows(
    products: tuple[str, ...], factories: tuple[str, ...], particles: tuple[str, ...], *,
    load_report: Callable[[str], AoiTtReportViewModel], end_date: date,
    step_desc_map: dict[str, str],
) -> Iterator[ReportChartRow]:
    for product in products:
        report = load_report(product)
        details, indicators = report.tt_details_df, report.indicators_df
        if details.empty or indicators.empty:
            continue
        if "particle_size" not in details.columns:
            details = details.assign(particle_size="Total")
        oled = details["factory"].eq("OLED")
        selected_particles = details["particle_size"].isin(particles) & ~oled
        oled_total = oled & details["particle_size"].eq("Total")
        details = details.loc[details["factory"].isin(factories) & (selected_particles | oled_total)]
        if details.empty:
            continue
        yield from iter_aoi_tt_pdf_rows(
            product, step_desc_map, tt_details_df=details, spec_df=report.spec_df,
            indicators_df=indicators.loc[indicators["factory"].isin(factories)], end_date=end_date,
        )


@st.fragment
def render_aoi_tt_pdf_export(
    *, start_date: date, end_date: date, load_report: Callable[[str], AoiTtReportViewModel],
    load_step_desc_map: Callable[[], dict[str, str]],
) -> None:
    if not is_admin_mode(st.query_params):
        clear_report_export(EXPORT_KEY)
        return
    enabled = tuple(ConfigLoader.get_enabled_products())
    if not enabled:
        clear_report_export(EXPORT_KEY)
        return

    with st.expander("TT 报告导出（PDF）", expanded=False):
        products = _select_export_scope(
            "导出产品", key=PRODUCT_SELECTION_KEY, options=enabled, default=enabled,
            format_func=get_product_label_formatter(), help="留空时导出全部已启用产品。",
        )
        factories = _select_export_scope(
            "导出厂别", key=FACTORY_SELECTION_KEY, options=INLINE_FACTORY_OPTIONS, default=("ARRAY",),
            help="留空时导出全部厂别。",
        )
        particles = ("Total",)
        if factories != ("OLED",):
            particles = _select_export_scope(
                "导出 Particle Size", key=PARTICLE_SELECTION_KEY, options=PARTICLE_SIZE_OPTIONS, default=("Total",),
                help="留空时导出全部粒径。OLED 始终导出 Total。",
            )
        particle_label = "、".join(particles)
        if "OLED" in factories and particles != ("Total",):
            particle_label += "（OLED 为 Total）"
        st.caption(
            f"待导出 {len(products)} 款产品，厂别 {'、'.join(factories)}，粒径 {particle_label}。"
            "每个站点、Code 和粒径组合包含月周天、By Lot、By Sheet 三张图。"
        )
        revisions = tuple(get_indicator_product_revision("aoi_tt_oos", product) for product in products)

        def build() -> bytes:
            if not set(products).issubset(ConfigLoader.get_enabled_products()):
                raise ReportExportError("导出产品范围已变化，请刷新页面后重试。")
            rows = _iter_report_rows(
                products, factories, particles, load_report=load_report, end_date=end_date,
                step_desc_map=load_step_desc_map(),
            )
            return build_chart_report_pdf(
                rows, title="AOI_TT监控报表", start_date=start_date, end_date=end_date,
                temp_root=ConfigLoader.get_project_root() / "output" / "tmp", products=products, factories=factories,
            )

        render_report_export_actions(
            key=EXPORT_KEY, selection=(enabled, products, factories, particles, start_date, end_date, revisions),
            filename=f"AOI_TT_{start_date}_{end_date}.pdf", build=build,
            scope_label=f"产品 {'、'.join(products)}，厂别 {'、'.join(factories)}，粒径 {particle_label}。"
                        f"期间 {start_date} ～ {end_date}。",
        )
