"""Independent administrator controls above the SPC product query gate."""
from datetime import date, datetime, time, timedelta
import logging
from zoneinfo import ZoneInfo

import streamlit as st
from streamlit.delta_generator import DeltaGenerator

from app.components.product_labels import get_product_label_formatter
from app.components.report_export import clear_report_export, render_report_export_actions
from app.sections.inline_domain.spc.point_download import build_point_archive
from app.sections.inline_domain.spc.spc_export import EXPORT_KEY
from app.utils.admin_mode import is_admin_mode
from src.shared_kernel.config import ConfigLoader

POINT_KEY = "spc_points"
LEDGERS = {
    "OOS": "spc_oos_decoration",
    "OOC": "spc_ooc_decoration",
    "CPK/CPM": "spc_cpk_cpm_decoration",
}


def default_point_window(today: date) -> tuple[datetime, datetime]:
    previous_tuesday = today - timedelta(days=today.weekday() + 6)
    return datetime.combine(previous_tuesday, time(12)), datetime.combine(today, time(12))


@st.fragment
def _render_ledger() -> None:
    kind = st.selectbox("预警类型", list(LEDGERS), index=None, placeholder="请选择台账",
                        key="spc_ledger_type")
    if not kind:
        return
    try:
        path = ConfigLoader.get_domain_resource_path("inline_domain", LEDGERS[kind])
        payload = path.read_bytes()
    except FileNotFoundError:
        st.info("暂无该类型的预警台账。")
        return
    except Exception:
        logging.getLogger(__name__).exception("Failed to read SPC ledger %s", kind)
        st.error("预警台账暂时无法读取，请稍后重试。")
        return
    if not payload:
        st.info("暂无该类型的预警台账。")
        return
    st.caption("下载完整工作簿，包含所有产品的工作表。")
    st.download_button(
        "下载预警台账", payload, file_name=path.name, on_click="ignore",
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        key=f"spc_download_{LEDGERS[kind]}",
    )


@st.fragment
def _render_points() -> None:
    enabled = ConfigLoader.get_enabled_products()
    if not enabled:
        clear_report_export(POINT_KEY)
        st.info("暂无可导出的产品。")
        return
    key = "spc_points_products"
    previous = st.session_state.get(key, [])
    if any(product not in enabled for product in previous):
        st.session_state[key] = [product for product in previous if product in enabled]
    selected = st.multiselect(
        "点位产品", enabled, key=key, format_func=get_product_label_formatter(),
        placeholder="留空导出全部已启用产品",
    )
    products = tuple(code for code in enabled if not selected or code in selected)
    start_default, end_default = default_point_window(datetime.now(ZoneInfo("Asia/Shanghai")).date())
    left, right = st.columns(2)
    start = left.datetime_input("开始时间", start_default, step=60, key="spc_points_start")
    end = right.datetime_input("结束时间", end_default, step=60, key="spc_points_end")
    if start is None or end is None or start > end:
        clear_report_export(POINT_KEY)
        st.error("请填写完整时间，开始时间不能晚于结束时间。")
        return
    if (end.date() - start.date()).days > 93:
        clear_report_export(POINT_KEY)
        st.error("开始和结束日期最多相隔 93 天。")
        return
    st.caption(
        f"共 {len(products)} 款产品，按上海时间筛选，包含起止时刻。"
        "按产品生成 Excel，每份最多 50,000 条点位，统一打包下载。"
    )
    if end > ConfigLoader.get_report_cutoff_policy().boundary():
        st.caption("结束时间超出报表截止时刻，仅可导出已有快照覆盖的前推数据。")
    render_report_export_actions(
        key=POINT_KEY, selection=(products, start, end),
        filename=f"SPC_点位明细_{start:%Y%m%d_%H%M}_{end:%Y%m%d_%H%M}.zip",
        build=lambda: build_point_archive(products, start, end),
        format_label="ZIP", mime="application/zip", item_label="点位明细",
        scope_label=f"{'、'.join(products)} · {start:%Y-%m-%d %H:%M} 至 {end:%Y-%m-%d %H:%M}",
    )


def render_spc_console(product: str | None) -> DeltaGenerator | None:
    """Return the PDF tab for the page to fill once its report inputs are ready."""
    if not is_admin_mode():
        clear_report_export(POINT_KEY)
        clear_report_export(EXPORT_KEY)
        return None
    with st.expander("控制台", expanded=False):
        pdf, ledger, points = st.tabs(["SPC 报告导出", "预警中心 · 台账维护", "点位明细导出"])
        with ledger:
            _render_ledger()
        with points:
            _render_points()
        if not product:
            clear_report_export(EXPORT_KEY)
            pdf.caption("请先在页头查询产品，再生成该产品的 PDF 报告。")
    return pdf
