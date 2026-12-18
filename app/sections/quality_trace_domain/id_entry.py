"""Common single-type batch entry for quality history and concentration reports."""
from functools import partial
from hashlib import sha256

import streamlit as st

from .history import inputs


def _upload_changed(prefix: str, clear) -> None:
    clear()
    st.session_state.pop(f"{prefix}_parsed", None)


def _file_rows(kind: str, prefix: str, clear, product: str | None) -> list[inputs.Row]:
    changed = partial(_upload_changed, prefix, clear)
    cache_key = f"{prefix}_parsed"
    field = f"{kind}_id"
    scope = f"产品列留空时使用 {product}，填写时须与所选产品一致。" if product else "产品列可选，留空的行查询全部启用产品。"
    st.caption(scope + "每个 ID 单独占一格。XLSX 仅支持单工作表，请将 ID 列设为文本。")
    st.download_button("下载 CSV 模板", data=f"product,{field}\r\n".encode("utf-8-sig"),
                       file_name=f"{kind.title()}追溯模板.csv", mime="text/csv", on_click="ignore")
    file = st.file_uploader("上传 CSV 或 XLSX", type=["csv", "xlsx"], max_upload_size=2,
                            key=f"{prefix}_upload_{kind}", on_change=changed)
    if file is None:
        return []
    header = st.checkbox("首行是列名", value=True, key=f"{prefix}_header", on_change=changed)
    data = file.getvalue()
    token = sha256(data).hexdigest()
    identity = token, header, file.name
    cached = st.session_state.get(cache_key)
    if not cached or identity != cached[0]:
        cached = identity, inputs.read_file(file.name, data, header)
        st.session_state[cache_key] = cached
    table = cached[1]
    other = "sheet" if kind == "lot" else "lot"
    excluded = {other, f"{other}id", "片号" if kind == "lot" else "批号"}
    columns = [None, *(col for col in table.columns
                       if col.lower().replace("_", "").replace(" ", "") not in excluded)]
    if len(columns) <= len(table.columns):
        st.caption(f"本次只读取 {kind.title()} ID，已忽略 {other.title()} 列。")
    defaults = {col.lower(): i for i, col in enumerate(columns) if col}
    product_column, identifier = [
        region.selectbox(title, columns, index=defaults.get(key, 0),
                         format_func=lambda x: x or "未指定",
                         key=f"{prefix}_{kind}_{key}_{token[:16]}_{header}", on_change=clear)
        for region, (key, title) in zip(st.columns(2), (("product", "产品列"), (field, f"{kind.title()} 列")))
    ]
    if not identifier:
        raise inputs.InputError(f"请选择 {kind.title()} 所在的列。")
    return table.mapped(product_column, identifier if kind == "lot" else None,
                        identifier if kind == "sheet" else None)


def preview(products: list[str], *, prefix: str, clear, lot_help: str,
            product: str | None = None, default_type: int = 0) -> inputs.Preview:
    changed = partial(_upload_changed, prefix, clear)
    method, selection = st.columns([1, 2])
    mode = method.radio("输入方式", ["批量输入", "上传文件"], horizontal=True,
                        key=f"{prefix}_mode", on_change=changed)
    label = selection.radio("查询对象", ["Lot ID", "Sheet ID"], horizontal=True, index=default_type,
                            key=f"{prefix}_id_type", on_change=changed)
    kind = "lot" if label == "Lot ID" else "sheet"
    if kind == "lot":
        st.caption(lot_help)
    if mode == "上传文件":
        return inputs.group(_file_rows(kind, prefix, clear, product), products, selected_product=product)
    scope = f"查询 {product}。" if product else "查询全部启用产品。"
    st.caption(scope + "多个 ID 用换行、逗号或空格分隔，每次最多 1,000 个不同的 ID。")
    value = st.text_area(label, placeholder="粘贴一个或多个批号" if kind == "lot" else "粘贴一个或多个片号",
                         key=f"{prefix}_{kind}s", max_chars=130000, on_change=clear)
    return inputs.group(inputs.paste(product, value if kind == "lot" else "",
                                     value if kind == "sheet" else ""), products)


def validate(preview: inputs.Preview, prefix: str) -> bool:
    if preview.stats:
        total = len(preview.lines)
        duplicate = sum(row["重复 ID"] for row in preview.stats)
        st.caption(f"待查询 {total} 个 ID，已合并 {duplicate} 个重复项。")
        kind = st.session_state[f"{prefix}_id_type"].split()[0]
        st.dataframe(preview.stats, column_order=["产品", kind, "重复 ID"], hide_index=True, width="stretch")
    if preview.errors:
        st.warning(f"有 {len(preview.errors)} 行输入需要修正，请核对后再提交。")
        st.dataframe(preview.errors, hide_index=True, width="stretch")
    return bool(preview.groups) and not preview.errors
