"""Interactive Code analysis isolated from the dashboard's data and alerts."""

from datetime import date
from functools import cache

import pandas as pd
import streamlit as st

from app.components.code_selector import DEFAULT_MONTHLY_RATE_THRESHOLD, create_group_batch_selection_ui
from app.components.report_export import clear_report_export
from app.sections.yield_domain.report_export import YIELD_PAYLOAD_EXPORT_KEY, render_yield_data_export
from app.sections.yield_domain.yield_dashboard import render_code_compact_expanders
from app.utils.admin_mode import is_admin_mode
from src.shared_kernel.config import ConfigLoader


@st.fragment
def render_code_analysis_section(
    master_df: pd.DataFrame,
    *,
    warning_lines: dict | None,
    mwd_code_data: dict,
    lot_data: dict,
    sheet_data: dict,
    mapping_data: pd.DataFrame | None,
    hotspot_scripts: list,
    product_code: str,
    mapping_layout: dict | None = None,
    rate_threshold: float = DEFAULT_MONTHLY_RATE_THRESHOLD,
    detail_loader=None,
    data_signature: str = '',
    report_period: tuple[date, date] | None = None,
) -> None:
    """Filter and render the payload supplied by the latest full dashboard run.

    Widget interactions rerun only this section. Product changes and header
    refreshes remain full app runs and supply updated data to the fragment.
    """
    st.subheader("2️⃣ 入库不良率分析 (Code Level)")
    selection = create_group_batch_selection_ui(
        source_data=master_df,
        key_prefix="unified_focus",
        rate_threshold=rate_threshold,
    )
    selected_groups = selection.get("groups", [])
    codes_by_group = selection.get("codes_by_group", {})
    can_export = (
        report_period is not None and detail_loader is not None and selection.get("should_render", False)
        and bool(selected_groups and codes_by_group) and is_admin_mode(st.query_params)
        and product_code in ConfigLoader.get_enabled_products()
    )
    if not can_export:
        clear_report_export(YIELD_PAYLOAD_EXPORT_KEY)
    if not selected_groups or not codes_by_group:
        st.info("请至少选择一个 Defect Group 和 Defect Code。")
        return
    if not selection.get("should_render", False):
        st.info("当前筛选条件尚未查询。")
        return

    if detail_loader is not None:
        from app.sections.yield_domain.lazy_details import render_lazy_code_groups
        pairs = [(str(group), str(code)) for group in selected_groups for code in codes_by_group.get(group, [])]
        export_slot = st.container() if can_export else None
        load_details = cache(detail_loader) if can_export else detail_loader
        render_lazy_code_groups(
            pairs=pairs, warning_lines=warning_lines or {}, mwd_code_data=mwd_code_data,
            lot_data=lot_data, detail_loader=load_details, hotspot_scripts=hotspot_scripts,
            product_code=product_code, mapping_layout=mapping_layout,
            data_signature=data_signature, key_prefix='yield_manual', first_expanded=True,
        )
        if export_slot is not None:
            with export_slot:
                render_yield_data_export(
                    period=report_period, pairs=pairs, warning_lines=warning_lines or {},
                    mwd_code_data=mwd_code_data, lot_data=lot_data, detail_loader=load_details,
                    hotspot_scripts=hotspot_scripts, product_code=product_code,
                    mapping_layout=mapping_layout, data_signature=data_signature,
                )
        return

    render_code_compact_expanders(
        selected_groups=selected_groups,
        codes_by_group=codes_by_group,
        warning_lines=warning_lines,
        mwd_code_data=mwd_code_data,
        lot_data=lot_data,
        sheet_data=sheet_data,
        mapping_data=mapping_data,
        hotspot_scripts=hotspot_scripts,
        product_code=product_code,
        mapping_layout=mapping_layout,
    )
