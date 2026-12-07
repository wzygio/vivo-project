"""Separate PDF export controls for station and evaporation-chamber Q-Time."""

from collections.abc import Iterator
from datetime import date
import logging

import streamlit as st

from app.charts.indicator_domain.qtime.chart import build_qtime_figure
from app.charts.indicator_domain.qtime.chamber_chart import build_chamber_figure
from app.charts.report_pdf import ReportChartRow
from app.components.product_labels import get_product_label_formatter
from app.components.report_export import clear_report_export, render_report_pdf_export
from app.sections.indicator_domain.qtime.chamber_dashboard import CHAMBER_LINES, filter_chamber_details
from app.utils.admin_mode import is_admin_mode
from src.indicator_domain.application.qtime.cached_monitoring import get_qtime_decision_file_stat
from src.indicator_domain.application.qtime.chamber_cache import cached_chamber_report
from src.indicator_domain.application.qtime.chamber_service import ChamberQTimeService, validate_chamber_dates
from src.indicator_domain.application.qtime.dtos import QTimeStepOption, Shop
from src.indicator_domain.application.qtime.errors import QTimeDataAccessError
from src.indicator_domain.application.qtime.service import QTimeReportService, get_station_report_start
from src.indicator_domain.core.qtime.chamber import CHAMBERS
from src.shared_kernel.config import ConfigLoader

EXPORT_KEY = "qtime_report_pdf"
STATION_REPORT = "重点站点"
CHAMBER_REPORT = "蒸镀腔室"
logger = logging.getLogger(__name__)


def _station_rows(
    service: QTimeReportService, *, shop: Shop, as_of: date, products: list[str],
    selected_steps: list[QTimeStepOption], all_steps: tuple[QTimeStepOption, ...],
) -> Iterator[ReportChartRow]:
    result = service.get_current_monitoring(
        shop=shop, step_descriptions=tuple(option.step_desc for option in all_steps),
        products=(), as_of=as_of, initialize_decisions=False,
    )
    details = result.details
    if details.empty:
        return
    note = {"stale": "（旧快照）", "unknown": "（数据新鲜度未确认）"}.get(result.data_health["status"], "")
    selected = details.loc[details["prodcode"].isin(products)]
    for step in selected_steps:
        by_product = selected.loc[selected["step_desc"].eq(step.step_desc)].groupby("prodcode", sort=True)
        for product, points in by_product:
            yield ReportChartRow(
                str(product), shop, f"{step.label}{note}",
                (("Lot 等待时长", build_qtime_figure(points, title=str(product))),),
            )


def _chamber_rows(
    service: ChamberQTimeService, *, today: date, start: date, end: date,
    products: list[str], lines: list[str], chambers: list[str],
) -> Iterator[ReportChartRow]:
    report = cached_chamber_report(service, as_of=today, start_date=start, end_date=end)
    if report["details"].empty:
        return
    selected = filter_chamber_details(
        report["details"], enabled_products=service.enabled_products,
        products=products, lines=lines, chambers=chambers,
    )
    product_label = "、".join(products or service.enabled_products)
    for line, line_points in selected.groupby("line", sort=True):
        for chamber in chambers or CHAMBERS:
            points = line_points.loc[line_points["chamber"].eq(chamber)]
            if points["duration_seconds"].notna().any():
                label = chamber.replace("->", " → ")
                yield ReportChartRow(
                    product_label, "OLED", f"{line} | {label}",
                    ((label, build_chamber_figure(points, chamber=chamber, product_order=service.enabled_products)),),
                )


def _render_station_export(service: QTimeReportService, today: date) -> None:
    enabled = ConfigLoader.get_enabled_products()
    products = st.multiselect(
        "导出产品", enabled, default=enabled, key="qtime_pdf_station_products",
        format_func=get_product_label_formatter(),
    )
    shop = st.selectbox("导出厂别", ("ARRAY", "OLED", "TP"), key="qtime_pdf_station_shop")
    try:
        steps = service.get_filter_options(shop)["step_options"]
    except QTimeDataAccessError:
        logger.exception("Q-Time PDF station options read failed for shop=%s", shop)
        clear_report_export(EXPORT_KEY)
        st.error("导出站点暂不可用，请稍后重试。")
        return
    selected_steps = st.multiselect(
        "导出站点", steps, default=steps[:1], format_func=lambda option: option.label,
        key=f"qtime_pdf_station_steps_{shop}",
    )
    start = get_station_report_start(today)
    st.caption(f"站间报告期间 {start} ～ {today}。")
    if not products or not selected_steps:
        clear_report_export(EXPORT_KEY)
        st.info("请选择导出的产品和站点。")
        return
    decision_stat = get_qtime_decision_file_stat(service.decoration_path)
    render_report_pdf_export(
        key=EXPORT_KEY, title="重点站点 Q-Time 监控报表", filename=f"QTime_重点站点_{start}_{today}.pdf",
        selection=(STATION_REPORT, shop, tuple(products), tuple(selected_steps), tuple(steps),
                   str(service.decoration_path), decision_stat, ConfigLoader.get_indicator_data_exclusion()),
        start_date=start, end_date=today, show_expander=False,
        scope_label=f"产品 {'、'.join(products)}，厂别 {shop}，站点 {len(selected_steps)} 个。",
        build_rows=lambda: _station_rows(
            service, shop=shop, as_of=today, products=products, selected_steps=selected_steps, all_steps=steps,
        ),
    )


def _render_chamber_export(service: ChamberQTimeService, today: date) -> None:
    if not service.enabled_products:
        clear_report_export(EXPORT_KEY)
        st.info("暂无可导出的产品。")
        return
    dates = st.date_input(
        "导出日期范围", value=(today.replace(day=1), today), max_value=today, key="qtime_pdf_chamber_dates",
    )
    products = st.multiselect(
        "导出产品", service.enabled_products, key="qtime_pdf_chamber_products",
        format_func=get_product_label_formatter(), placeholder="全部",
    )
    lines = st.multiselect("导出线体", CHAMBER_LINES, key="qtime_pdf_chamber_lines", placeholder="全部")
    chambers = st.multiselect(
        "导出腔室", CHAMBERS, default=CHAMBERS[:1], format_func=lambda value: value.replace("->", " → "),
        key="qtime_pdf_chamber_names", placeholder="全部",
    )
    if not isinstance(dates, tuple) or len(dates) != 2:
        clear_report_export(EXPORT_KEY)
        st.info("请选择完整的导出日期范围。")
        return
    start, end = dates
    try:
        validate_chamber_dates(today, start, end)
    except ValueError as error:
        clear_report_export(EXPORT_KEY)
        st.error(str(error))
        return
    render_report_pdf_export(
        key=EXPORT_KEY, title="蒸镀腔室 Q-Time 监控报表", filename=f"QTime_蒸镀腔室_{start}_{end}.pdf",
        selection=(CHAMBER_REPORT, today, tuple(products), tuple(lines), tuple(chambers), service.cache_signature()),
        start_date=start, end_date=end, show_expander=False,
        scope_label=f"产品 {'、'.join(products or service.enabled_products)}，线体 {'、'.join(lines or CHAMBER_LINES)}，"
                    f"腔室 {len(chambers or CHAMBERS)} 个。",
        build_rows=lambda: _chamber_rows(
            service, today=today, start=start, end=end, products=products, lines=lines, chambers=chambers,
        ),
    )


@st.fragment
def render_qtime_report_export(station_service: QTimeReportService, chamber_service: ChamberQTimeService) -> None:
    if not is_admin_mode():
        clear_report_export(EXPORT_KEY)
        return
    today = date.today()
    with st.expander("Q-Time 报告导出（PDF）", expanded=False):
        kind = st.radio("导出类型", (STATION_REPORT, CHAMBER_REPORT), horizontal=True, key="qtime_pdf_kind")
        if kind == STATION_REPORT:
            _render_station_export(station_service, today)
        else:
            _render_chamber_export(chamber_service, today)
