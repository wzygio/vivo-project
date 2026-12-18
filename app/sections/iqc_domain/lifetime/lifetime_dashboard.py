"""Enabled product scope, measurement filters and grouped lifetime presentation."""

import logging
from collections.abc import Callable
from datetime import date
from hashlib import sha256

import pandas as pd
import streamlit as st

from app.components.product_labels import get_product_label_formatter
from app.charts.iqc_domain.lifetime import METRICS, build_screen_chart, ordered_screens, screen_metrics
from app.charts.iqc_domain.lifetime_pdf import build_lifetime_pdf
from app.charts.report_pdf import ReportExportError
from app.components.report_export import clear_report_export, render_report_export_actions
from app.utils.admin_mode import is_admin_mode
from app.sections.shared.alert_results import read_alert_result
from app.sections.iqc_domain.lifetime.ledger_admin import render_lifetime_ledger_admin
from src.iqc_domain.application.lifetime.service import LifetimeReportService
from src.iqc_domain.composition import build_lifetime_alert_store, build_lifetime_service, load_lifetime_specs
from src.iqc_domain.core.lifetime.alerts import LIFETIME_THRESHOLD, evaluate_lifetime_specs
from src.iqc_domain.core.lifetime.report import BATCH_COLUMN, filter_report
from src.shared_kernel.config import ConfigLoader

logger = logging.getLogger(__name__)
EXPORT_KEY = 'iqc_lifetime_pdf'


@st.cache_data(ttl=ConfigLoader.get_cache_ttl_seconds(), max_entries=1, show_spinner=False)
def fetch_report_payload(enabled_products: tuple[str, ...] | None = None,
                         numbering_version: tuple[str, int, int] | None = None) -> pd.DataFrame:
    """Cache anonymous public facts with the 蒸镀批次 header. Failed reads are never cached."""
    service = (build_lifetime_service() if enabled_products is None
               else build_lifetime_service(enabled_products=enabled_products))
    return service.get_report()


def _select(
    label: str, options: list[str], key: str, *, format_func: Callable[[str], str] = str,
) -> list[str]:
    if key in st.session_state:
        st.session_state[key] = [v for v in st.session_state[key] if v in options]
    return st.multiselect(label, options, placeholder='全部', key=key, format_func=format_func)


def _selectors(
    frame: pd.DataFrame, enabled_products: list[str], key: str, prefix: str = '',
) -> tuple[list[str], list[str], list[str]]:
    product_column, status_column, batch_column = st.columns(3)
    with product_column:
        products = _select(
            prefix + '产品型号', enabled_products, f'{key}_products',
            format_func=get_product_label_formatter(),
        )
    with status_column:
        scope = filter_report(frame, products, [])
        statuses = _select(prefix + '产品状态', sorted(scope['产品状态'].dropna().unique().tolist()),
                           f'{key}_statuses')
    with batch_column:
        scope = filter_report(scope, [], [], statuses)
        batches = _select(prefix + BATCH_COLUMN, sorted(scope[BATCH_COLUMN].unique().tolist()),
                          f'{key}_batches')
    return products, batches, statuses


@st.fragment
def render_lifetime_export(
    frame: pd.DataFrame, enabled_products: list[str], specs: dict[tuple[str, str], float],
) -> None:
    with st.expander('报告导出（PDF）'):
        st.caption('各项留空表示全部，导出范围独立于下方查询。报告包含批次概览、曲线和全部匿名明细，不含预警。')
        products, batches, statuses = _selectors(frame, enabled_products, EXPORT_KEY, '导出')
        selected = filter_report(frame, products, batches, statuses)
        if selected.empty:
            clear_report_export(EXPORT_KEY)
            st.info('所选范围暂无可导出的寿命测试记录。')
            return
        scope = tuple(p for p in enabled_products if not products or p in products)
        label = (f'{selected["产品型号"].nunique()} 款产品有数据，'
                 f'{selected.groupby(["产品型号", BATCH_COLUMN]).ngroups} 个产品批次组，'
                 f'共 {len(selected)} 条记录。')
        st.caption('待导出范围内，' + label)
        revision = sha256(pd.util.hash_pandas_object(selected, index=False).values.tobytes()).digest()
        today = date.today()

        def build() -> bytes:
            if not set(scope).issubset(ConfigLoader.get_enabled_products(strict=True)):
                raise ReportExportError('产品范围已变化，请刷新页面后重试。')
            return build_lifetime_pdf(
                selected, specs, products=scope, generated=today,
                temp_root=ConfigLoader.get_project_root() / 'output' / 'tmp',
            )

        render_report_export_actions(
            key=EXPORT_KEY, selection=(scope, tuple(batches), tuple(statuses), revision, specs, today),
            filename=f'寿命测试报表_{today}.pdf', build=build, scope_label='已生成报告，' + label,
        )


def _render_filters(
    frame: pd.DataFrame, enabled_products: list[str],
) -> tuple[list[str], list[str], list[str]] | None:
    with st.container(border=True):
        products, batches, statuses = _selectors(frame, enabled_products, 'iqc_lifetime')
        submitted = st.button('查询', type='primary', key='iqc_lifetime_query')
    applied_key = 'iqc_lifetime_submitted_filters'
    if submitted:
        st.session_state[applied_key] = (products, batches, statuses)
    if applied_key not in st.session_state:
        return None
    draft = (products, batches, statuses)
    # Draft selectors remain linked, while results use the last submitted filters.
    products, batches, statuses = st.session_state[applied_key]
    products = [value for value in products if value in enabled_products]
    scope = filter_report(frame, products, [])
    statuses = [value for value in statuses if value in scope['产品状态'].dropna().unique()]
    scope = filter_report(scope, [], [], statuses)
    batches = [value for value in batches if value in scope[BATCH_COLUMN].unique()]
    st.session_state[applied_key] = (products, batches, statuses)
    if draft != (products, batches, statuses):
        st.caption('筛选条件已修改，当前仍展示上次查询结果；点击“查询”更新。')
    return products, batches, statuses


def _render_trends(frame: pd.DataFrame, specs: dict[tuple[str, str], float]) -> None:
    st.subheader('寿命数据曲线图')
    for index, ((product, batch), scope) in enumerate(
        frame.groupby(['产品型号', BATCH_COLUMN], sort=True)
    ):
        with st.expander(f'{product} · {batch}', expanded=True):
            evaluations = evaluate_lifetime_specs(scope, specs)
            for metric in METRICS:
                _render_metric_charts(scope, metric, index, specs, evaluations)


def _render_metric_charts(
    scope: pd.DataFrame, metric: str, group_index: int,
    specs: dict[tuple[str, str], float], evaluations: pd.DataFrame,
) -> None:
    screens = [s for s in ordered_screens(scope) if metric in screen_metrics(s)]
    with st.expander(metric, expanded=True):
        if not screens:
            st.info('该组暂无 W 画面测点。')
            return
        for offset in range(0, len(screens), 2):
            for screen, column in zip(screens[offset:offset + 2], st.columns(2)):
                group = scope.loc[scope['测试画面'].eq(screen)]
                with column:
                    _render_screen_chart(group, str(screen), metric,
                                         f'{group_index}_{metric}_{screen}', specs, evaluations)


def _render_screen_chart(
    group: pd.DataFrame, screen: str, metric: str, chart_index: str,
    specs: dict[tuple[str, str], float], evaluations: pd.DataFrame,
) -> None:
    st.text(screen)
    st.caption(f'{group["样品编号"].nunique()} 个样品 · {len(group)} 个测点')
    figure = build_screen_chart(group, metric, specs, evaluations)
    if figure is not None:
        st.plotly_chart(figure, width='stretch',
                        key=f'iqc_lifetime_chart_{chart_index}',
                        config={'displayModeBar': False, 'scrollZoom': False})
    else:
        st.info(f'该组暂无有效{metric}测点。')


def _render_details(frame: pd.DataFrame) -> None:
    st.subheader('寿命测试明细')
    st.caption(f'共 {len(frame)} 条记录')
    st.dataframe(frame.reset_index(drop=True), hide_index=True, width='stretch')


def _render_alert_center(result: dict) -> None:
    state = result['state']
    with st.expander('寿命测试预警中心', expanded=state in ('alert', 'error')):
        st.caption(f'全部已启用产品 · 效率衰减或亮度衰减在规格时间点低于 {LIFETIME_THRESHOLD:g} 时预警。')
        if state == 'error':
            st.error(result['message'])
        elif state == 'alert':
            alerts = result['alerts']
            st.error(f'发现 {len(alerts)} 个低于 {LIFETIME_THRESHOLD:g} 的规格点。')
            st.dataframe(alerts, hide_index=True, width='stretch', column_config={
                '规格点数值': st.column_config.NumberColumn(format='plain'),
            })
        elif state == 'no_data':
            st.info('暂无可判定的寿命测试规格点。')
        else:
            st.success(f'未发现低于 {LIFETIME_THRESHOLD:g} 的规格点。')


def render_lifetime_dashboard(
    service: LifetimeReportService | None = None, *, saved_alert_result: dict | None = None,
) -> None:
    render_lifetime_ledger_admin()
    _render_alert_center(saved_alert_result if saved_alert_result is not None
                         else read_alert_result('iqc_lifetime_oos', '', date.today()))
    try:
        enabled_products = list(dict.fromkeys(ConfigLoader.get_enabled_products(strict=True)))
        with st.spinner('正在读取寿命测试数据…'):
            frame = (service.get_report() if service is not None
                     else fetch_report_payload(tuple(enabled_products), build_lifetime_alert_store().numbering_version()))
    except Exception as exc:
        logger.error('LIFETIME_REPORT_UNAVAILABLE exception_type=%s', type(exc).__name__)
        clear_report_export(EXPORT_KEY)
        st.error('寿命测试数据暂时无法读取，请稍后刷新重试。')
        return
    # Apply the allowlist even when "all" is selected; never send disabled facts to UI.
    frame = frame.loc[frame['产品型号'].isin(enabled_products)].copy()
    try:
        specs = load_lifetime_specs()
    except Exception as exc:
        logger.error('LIFETIME_SPECS_UNAVAILABLE exception_type=%s', type(exc).__name__)
        st.warning('寿命规格暂时无法读取，曲线仅展示测试数据和预测线。')
        specs = {}
    if is_admin_mode():
        render_lifetime_export(frame, enabled_products, specs)
    else:
        clear_report_export(EXPORT_KEY)
    render_lifetime_interaction(frame, enabled_products, specs)


@st.fragment
def render_lifetime_interaction(
    frame: pd.DataFrame, enabled_products: list[str], specs: dict[tuple[str, str], float],
) -> None:
    """Reuse the page's loaded facts while editing the linked draft selectors."""
    filters = _render_filters(frame, enabled_products)
    if filters is None:
        st.info('请点击“查询”查看寿命测试数据。')
        return
    products, batches, statuses = filters
    selected = filter_report(frame, products, batches, statuses)
    if selected.empty:
        st.info('没有符合筛选条件的寿命测试记录，请调整筛选条件或稍后刷新。')
        return
    st.caption(f'样品按产品型号、{BATCH_COLUMN}和测试画面分别编号。新样品在首次巡检发布前显示临时编号。衰减值按比例展示。')
    with st.container(key='iqc_lifetime_manual_results'):
        _render_trends(selected, specs)
        _render_details(selected)
