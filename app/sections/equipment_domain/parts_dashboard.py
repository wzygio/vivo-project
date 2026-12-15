# app/sections/parts_dashboard.py
"""
[前端组件] 关键备件报表的积木式渲染模块。
"""

import streamlit as st
import pandas as pd
from datetime import date, datetime
from numbers import Real
from typing import List
from src.equipment_domain.core.parts_alerts import PARTS_PUBLIC_COLUMNS


PARTS_TABLE_COLUMN_ORDER = PARTS_PUBLIC_COLUMNS


@st.fragment
def render_parts_report_interaction(report_df: pd.DataFrame, *, last_update: str) -> None:
    """Filter already loaded facts without repeating source reads or publication."""
    from app.sections.equipment_domain.parts_filters import apply_parts_filters, render_parts_filters

    factories, equipment_types, part_types = render_parts_filters(report_df)
    filtered_df = apply_parts_filters(
        report_df, selected_factories=factories, selected_equipment_types=equipment_types,
        selected_part_types=part_types,
    )
    render_parts_metrics(
        total_count=len(filtered_df),
        over_count=int(filtered_df["预警状态"].eq("超规").sum()) if not filtered_df.empty else 0,
        warning_count=int(filtered_df["预警状态"].eq("预警").sum()) if not filtered_df.empty else 0,
        normal_count=int(filtered_df["预警状态"].eq("正常").sum()) if not filtered_df.empty else 0,
        last_update=last_update,
    )
    st.markdown("### 📋 备件寿命明细列表")
    render_parts_table(filtered_df)


def render_parts_alert_center(alerts: pd.DataFrame, *, has_source_data: bool) -> None:
    with st.expander('超规备件预警中心（使用进度 > 100%）', expanded=not alerts.empty):
        if not alerts.empty:
            st.error(f'检测到 {len(alerts)} 项超规备件，请关注。')
            public = _prepare_parts_table(alerts)
            st.dataframe(public, hide_index=True, width='stretch', column_config={
                '使用进度': st.column_config.NumberColumn('使用进度 (%)', format='%.2f%%'),
                '测量时间': st.column_config.TextColumn('测量时间'),
                '站点': st.column_config.TextColumn('站点'),
            })
        elif has_source_data:
            st.success('当前未发现使用进度超过 100% 的备件。')
        else:
            st.info('当前暂无备件监控数据。')


def _format_mixed_value(value: object, decimals: int = 2) -> str:
    if pd.isna(value):
        return ""
    if isinstance(value, (date, datetime, pd.Timestamp)):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, Real):
        formatted = f"{value:.{decimals}f}"
        return formatted.rstrip("0").rstrip(".") if decimals else formatted
    return str(value)


def _prepare_parts_table(df: pd.DataFrame) -> pd.DataFrame:
    """在前端边界排除内部字段，混合列统一为文本以兼容 Arrow。"""
    result = df.loc[:, [col for col in PARTS_TABLE_COLUMN_ORDER if col in df.columns]].copy()
    if "厂别" in result:
        result["厂别"] = result["厂别"].astype("string").str.strip().str.upper()
    if "测量时间" in result:
        result["测量时间"] = pd.to_datetime(
            result["测量时间"], errors="coerce"
        ).dt.strftime("%Y-%m-%d").fillna("")
    if "站点" in result:
        result["站点"] = (
            result["站点"].astype("string").str.strip()
            .str.replace(r"(?<!\S)(\d+)\.0+(?!\S)", r"\1", regex=True)
        )
    for column in ("测量值", "寿命规格"):
        if column in result and not pd.api.types.is_numeric_dtype(result[column]):
            numeric = pd.to_numeric(result[column], errors="coerce")
            result[column] = (
                numeric if numeric.notna().equals(result[column].notna())
                else result[column].map(
                    lambda value: _format_mixed_value(
                        value, decimals=0 if column == "测量值" else 2,
                    )
                )
            )
    if "测量值" in result and pd.api.types.is_numeric_dtype(result["测量值"]):
        result["测量值"] = result["测量值"].round().astype("Int64")
    return result


def _configure_mixed_columns(df: pd.DataFrame, config: dict) -> None:
    for column, help_text in (
        ("测量值", "当前累计测量值或备件更换日期"),
        ("寿命规格", "备件额定寿命，含按年限管理的规格"),
    ):
        if column in df and not pd.api.types.is_numeric_dtype(df[column]):
            config[column] = st.column_config.TextColumn(column, help=help_text)


def render_parts_header(title: str):
    """渲染页面标题行。"""
    st.title(title)


def render_parts_refresh_button() -> bool:
    """渲染数据刷新按钮。"""
    col_title, col_refresh = st.columns([6, 1])
    with col_refresh:
        clicked = st.button("🔄 刷新数据", width="stretch")
    return clicked


def render_factory_filter(available_factories: List[str]) -> str:
    """渲染旧版厂别筛选器，保留给外部兼容调用。"""
    if not available_factories:
        st.warning("无可用的厂别数据。")
        return ""
    return st.selectbox("🔽 厂别筛选", options=available_factories, index=0)


def render_parts_metrics(
    total_count: int,
    over_count: int,
    warning_count: int,
    normal_count: int,
    last_update: str,
):
    """
    渲染概览统计卡片（5 列 metric）。

    Args:
        total_count: 总备件数
        over_count: 超规数 (>100%)
        warning_count: 预警数 (>90%)
        normal_count: 正常数
        last_update: 最后更新时间字符串
    """
    col1, col2, col3, col4, col5 = st.columns(5)

    with col1:
        st.metric("总备件数", total_count)

    with col2:
        st.metric("🔴 超规", over_count)

    with col3:
        st.metric("⚠️ 预警", warning_count)

    with col4:
        st.metric("✅ 正常", normal_count)

    with col5:
        st.metric("最后更新", last_update if last_update else "—")


def render_parts_table(df: pd.DataFrame):
    """
    渲染备件明细，站点编码按文本展示。
    """
    if df.empty:
        st.info("当前筛选条件下没有数据。")
        return

    df = _prepare_parts_table(df)

    column_config = {
        "站点": st.column_config.TextColumn("站点"),
        "使用进度": st.column_config.ProgressColumn(
            "使用进度 (%)",
            help="累计测量值或已使用时长占额定寿命的百分比",
            format="%.0f%%",
            min_value=0,
            max_value=100,
        ),
        "预警状态": st.column_config.TextColumn("预警状态"),
        "测量值": st.column_config.NumberColumn(
            "测量值",
            help="当前累计测量值",
            format="%.0f",
        ),
        "寿命规格": st.column_config.NumberColumn(
            "寿命规格",
            help="备件额定寿命",
            format="%.0f",
        ),
        "测量时间": st.column_config.TextColumn(
            "测量时间",
            help="设备采集或寿命计算对应的日期",
        ),
    }

    _configure_mixed_columns(df, column_config)
    valid_columns = [col for col in PARTS_TABLE_COLUMN_ORDER if col in df.columns]

    st.dataframe(
        df[valid_columns],
        column_config=column_config,
        column_order=valid_columns,
        hide_index=True,
        width="stretch",
    )


def render_parts_table_selectable(df: pd.DataFrame) -> dict:
    """
    渲染可交互、支持单行点击选中的关键备件数据表。

    Args:
        df: 要展示的 DataFrame

    Returns:
        dict: 用户选中行状态字典
    """
    if df.empty:
        st.info("当前筛选条件下没有数据。")
        return {"selection": {"rows": []}}

    df = _prepare_parts_table(df)

    column_config = {
        "使用进度": st.column_config.ProgressColumn(
            "使用进度 (%)",
            help="累计测量值或已使用时长占额定寿命的百分比",
            format="%.0f%%",
            min_value=0,
            max_value=100,
        ),
        "预警状态": st.column_config.TextColumn("预警状态"),
        "测量值": st.column_config.NumberColumn(
            "测量值",
            help="当前累计测量值",
            format="%.0f",
        ),
        "寿命规格": st.column_config.NumberColumn(
            "寿命规格",
            help="备件额定寿命",
            format="%.0f",
        ),
        "测量时间": st.column_config.TextColumn(
            "测量时间",
            help="设备采集或寿命计算对应的日期",
        ),
    }

    _configure_mixed_columns(df, column_config)
    valid_columns = [col for col in PARTS_TABLE_COLUMN_ORDER if col in df.columns]

    selected_rows = st.dataframe(
        df[valid_columns],
        column_config=column_config,
        column_order=valid_columns,
        hide_index=True,
        width="stretch",
        on_select="rerun",
        selection_mode="single-row",
        key="parts_life_table",
    )

    return selected_rows
