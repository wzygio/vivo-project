"""A single, submit-gated report. Files and result snapshots stay in this session."""
from __future__ import annotations

from hashlib import sha256
from time import monotonic

import streamlit as st

from src.shared_kernel.config import ConfigLoader

from . import client, inputs, results

_STATE = "quality_trace_submitted"
_UPLOAD = "quality_trace_parsed"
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


def _upload_changed() -> None:
    _clear()
    st.session_state.pop(_UPLOAD, None)


def _file_rows() -> list[inputs.Row]:
    st.caption("产品列可选，留空的行查询全部启用产品。每个 ID 单独占一格。XLSX 仅支持单工作表，请将 ID 列设为文本。")
    st.download_button("下载 CSV 模板", data="product,lot_id,sheet_id\r\n".encode("utf-8-sig"),
                       file_name="追溯模板.csv", mime="text/csv", on_click="ignore")
    file = st.file_uploader("上传 CSV 或 XLSX", type=["csv", "xlsx"], max_upload_size=2,
                            key="quality_trace_upload", on_change=_upload_changed)
    if file is None:
        return []
    header = st.checkbox("首行是列名", value=True, key="quality_trace_header", on_change=_upload_changed)
    data = file.getvalue()
    token = sha256(data).hexdigest()
    identity = token, header, file.name
    cached = st.session_state.get(_UPLOAD)
    if not cached or identity != cached[0]:
        cached = identity, inputs.read_file(file.name, data, header)
        st.session_state[_UPLOAD] = cached
    table = cached[1]
    columns = [None, *table.columns]
    defaults = {col.lower(): i for i, col in enumerate(columns) if col}
    choices = []
    for region, (key, title) in zip(st.columns(3), (("product", "产品列"), ("lot_id", "Lot 列"),
                                                    ("sheet_id", "Sheet 列"))):
        choices.append(region.selectbox(title, columns, index=defaults.get(key, 0),
                                        format_func=lambda x: x or "未指定",
                                        key=f"quality_trace_{key}_{token[:16]}_{header}", on_change=_clear))
    return table.mapped(*choices)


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
    mode = st.radio("输入方式", ["批量输入", "上传文件"], horizontal=True,
                    key="quality_trace_mode", on_change=_upload_changed)
    if mode == "上传文件":
        return inputs.group(_file_rows(), products)
    st.caption("查询全部启用产品。多个 ID 用换行、逗号或空格分隔，Lot 和 Sheet 合计最多 1,000 个不同的 ID。")
    left, right = st.columns(2)
    lot = left.text_area("Lot ID", placeholder="粘贴一个或多个批号", key="quality_trace_lots",
                         max_chars=130000, on_change=_clear)
    sheet = right.text_area("Sheet ID", placeholder="粘贴一个或多个片号", key="quality_trace_sheets",
                           max_chars=130000, on_change=_clear)
    return inputs.group(inputs.paste(None, lot, sheet), products)


def _validate(preview: inputs.Preview) -> bool:
    if preview.stats:
        total = len(preview.lines)
        duplicate = sum(row["重复 ID"] for row in preview.stats)
        st.caption(f"待查询 {total} 个 ID，已合并 {duplicate} 个重复项。")
        st.dataframe(preview.stats, hide_index=True, width="stretch")
    if preview.errors:
        st.warning(f"有 {len(preview.errors)} 行输入需要修正，请核对后再提交。")
        st.dataframe(preview.errors, hide_index=True, width="stretch")
    return bool(preview.groups) and not preview.errors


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

    ready = _validate(preview)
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
