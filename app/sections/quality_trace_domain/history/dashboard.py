"""A single, submit-gated report. Files and result snapshots stay in this session."""
from __future__ import annotations

from time import monotonic

import streamlit as st

from src.shared_kernel.config import ConfigLoader

from .. import id_entry
from . import client, inputs, results

_STATE = "quality_trace_submitted"
_STEPS = {"全部": [], **{label: [key] for key, label in results.SECTION.items()}}
_MODULE_LABELS = {"IQC_LIFETIME": "IQC 寿命", "IQC_MATERIAL": "IQC 蒸镀材料"}


def _modules() -> list[str]:
    sections = _STEPS[st.session_state.quality_trace_steps]
    choices = ["SPC", "AOI_TT", "AOI_RS"]
    if sections != ["trend_history"]:
        choices.append("Q-Time")
    if sections != ["id_history"]:
        choices.extend(_MODULE_LABELS)
    return choices


def _section_changed() -> None:
    _clear()
    allowed = _modules()
    selected = st.session_state.get("quality_trace_modules", [])
    st.session_state.quality_trace_modules = [m for m in selected if m in allowed]


def _clear() -> None:
    st.session_state.pop(_STATE, None)


def _preview(products: list[str]) -> inputs.Preview:
    steps, modules = st.columns([1, 2])
    steps.selectbox("查询项目", list(_STEPS), key="quality_trace_steps", on_change=_section_changed)
    modules.multiselect(
        "追溯模块", _modules(), placeholder="全部适用模块（可多选）",
        format_func=lambda key: _MODULE_LABELS.get(key, key),
        key="quality_trace_modules", on_change=_clear,
        help="留空或全选时查询全部适用模块。"
             "Q-Time 仅查 ID 超规，IQC 仅查趋势关联。",
    )
    return id_entry.preview(
        products, prefix="quality_trace", clear=_clear,
        lot_help="查询时按产品从入库明细查找该批全部已入库的 Sheet，同时保留批号本身的超规记录。",
    )


@st.fragment
def render_report() -> None:
    try:
        products = ConfigLoader.get_enabled_products(strict=True)
        if not products:
            raise ValueError("empty scope")
    except (KeyError, TypeError, ValueError, OSError, RuntimeError):
        _clear()
        st.error("暂时无法加载产品清单，请稍后重试。")
        return
    try:
        preview = _preview(products)
    except inputs.InputError as exc:
        _clear()
        st.warning(str(exc))
        return

    ready = id_entry.validate(preview, "quality_trace")
    sections = _STEPS[st.session_state.quality_trace_steps]
    modules = st.session_state.quality_trace_modules
    identity = client.access_revision(), products, sections, modules, preview.groups
    if st.button("查询", type="primary", key="quality_trace_submit", disabled=not ready):
        _clear()
        with st.spinner("正在查询超规记录…"):
            payloads = {}
            messages = {}
            for product, ids in preview.groups.items():
                try:
                    payloads[product] = client.query(product, ids, sections, modules)
                except client.QueryError as exc:
                    messages[product] = str(exc)
        st.session_state[_STATE] = identity, monotonic(), payloads, messages

    state = st.session_state.get(_STATE)
    if state is None:
        return
    if not ready or identity != state[0] or monotonic() - state[1] >= 300:
        _clear()
        st.info("查询条件或结果时效已变化，请重新查询。")
        return
    for product, message in state[3].items():
        st.error(f"{product or '全部启用产品'} · {message}")
    for result in state[2].values():
        try:
            results.render(result, preview)
        except (KeyError, ValueError, AttributeError, TypeError):
            _clear()
            st.error("结果暂时无法展示，请重新查询。")
            return
