"""One request per explicit submission. Chart selection only reads the current session."""
import json
import re
from time import monotonic

import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

from app.components.product_labels import get_product_label_formatter
from app.sections.quality_trace_domain.history import client
from src.shared_kernel.config import ConfigLoader

_STATE = "concentration_result"
DIMENSIONS = {"week": "过货周", "day": "过货日", "chamber": "腔室"}
DECISIONS = {"concentrated": "集中", "not_concentrated": "未见集中", "insufficient": "证据不足"}
STATUS = {"ok": "已查询", "no_match": "无匹配", "partial": "覆盖不完整", "unavailable": "暂不可用"}


def metric(module: str) -> str:
    return {"SPC": "能力指数", "Q-Time": "平均规格占用率 (%)"}.get(module, f"{module} 平均缺陷数")


def chart(item: dict) -> go.Figure:
    groups = item["groups"]
    x = [g["label"] for g in groups]
    colors = ["#dd7642" if g["decision"] == "concentrated" else "#74b8c6" for g in groups]
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_bar(x=x, y=[g["count"] for g in groups], name="过货数", marker_color=colors,
                customdata=[DECISIONS[g["decision"]] for g in groups],
                hovertemplate="%{x} · %{y} " + item["unit"] + " · %{customdata}<extra></extra>")
    lines = ([("cpk", "CPK"), ("cpm", "CPM")] if item["module"] == "SPC"
             else [("value", metric(item["module"]))])
    for (field, name), color in zip(lines, ["#183f73", "#9c4884"]):
        fig.add_scatter(x=x, y=[g[field] for g in groups], name=name, mode="lines+markers",
                        secondary_y=True, line_color=color, connectgaps=False,
                        line_dash="dash" if field == "cpm" else "solid",
                        marker_size=5 if field == "cpm" else 9,
                        hovertemplate=name + " %{y:.3f}<extra></extra>")
    fig.update_xaxes(type="category", title_text=DIMENSIONS[item["dimension"]])
    fig.update_yaxes(title_text=f"过货数 ({item['unit']})", rangemode="tozero",
                     dtick=1 if max(g["count"] for g in groups) <= 8 else None,
                     tickformat="d", minallowed=0, secondary_y=False)
    fig.update_yaxes(title_text=metric(item["module"]), showgrid=False, secondary_y=True)
    fig.update_layout(height=430, hovermode="x unified", legend=dict(orientation="h", y=1.15),
                      margin=dict(l=12, r=12, t=60, b=24), bargap=0.4)
    return fig


def _title(item: dict) -> str:
    prefix = "集中 · " if any(g["decision"] == "concentrated" for g in item["groups"]) else ""
    station = item["step_id"] + (" → " if item["module"] == "Q-Time" else " / ") + item["parameter"]
    return prefix + " · ".join(filter(None, [item["product"], station,
                                              DIMENSIONS[item["dimension"]], item["period"]]))


def _results(data: dict, module: str) -> None:
    if not data["complete"]:
        st.warning("部分来源缺失、指标无法计算或数据未更新至今日，请核对覆盖范围。")
    if module == "Q-Time":
        st.info("批次线索 · 按片号前 9 位关联同批所有子批，按完整 Lot 计数，无法确认单片等待时间。")
    if module == "SPC" and not any(c["chamber_count"] for c in data["coverage"]):
        st.caption("当前选片没有可核验的过货腔室。")
    with st.expander("查询覆盖范围", expanded=not data["complete"]):
        st.dataframe([{"产品": c["product"], "状态": STATUS[c["status"]], "起始日": c["start"],
                       "截止日": c["end"], "关联输入片数": c["matched_sheets"]}
                      for c in data["coverage"]], hide_index=True, width="stretch")
    series = data["series"]
    if not series:
        st.info("当前查询范围没有匹配的过货分组。")
        return
    label = "较低能力指数" if module == "SPC" else metric(module)
    hits = [
        {"产品": s["product"], "起站" if module == "Q-Time" else "站点": s["step_id"],
         "终站" if module == "Q-Time" else "参数": s["parameter"],
         "维度": DIMENSIONS[s["dimension"]], "分组": " · ".join(filter(None, [s["period"], g["label"]])),
         f"过货数 ({s['unit']})": g["count"], "占比": f'{g["share"]:.1%}',
         label: g["value"], "其他组加权均值": g["baseline"]}
        for s in series for g in s["groups"] if g["decision"] == "concentrated"
    ]
    st.subheader(f"{module} · {len(series)} 项对比，{len(hits)} 个集中组")
    st.caption("橙色柱表示过货占比较高且指标较差。每组至少 3 个载体，需有可比较的其他组。集中性仅作排查线索。")
    if hits:
        st.dataframe(hits, hide_index=True, width="stretch", height="auto")
    elif all(g["decision"] == "insufficient" for s in series for g in s["groups"]):
        st.info("当前选片没有足够的可比组或有效指标，无法判定集中性。")
    index = st.selectbox("产品 / 站点 / 参数 / 分组", range(len(series)),
                         format_func=lambda i: _title(series[i]), key="concentration_chart")
    item = series[index]
    st.plotly_chart(chart(item), width="stretch", config={"scrollZoom": False})
    rows = [{DIMENSIONS[item["dimension"]]: g["label"], f"过货数 ({item['unit']})": g["count"],
             "占比": f"{g['share']:.1%}", "判定": DECISIONS[g["decision"]],
             **({"CPK": g["cpk"], "CPM": g["cpm"]} if module == "SPC" else {}),
             label: g["value"], "其他组加权均值": g["baseline"]} for g in item["groups"]]
    st.dataframe(rows, hide_index=True, width="stretch")
    st.download_button("下载全部分组 JSON", json.dumps(data, ensure_ascii=False, allow_nan=False),
                       "concentration.json", "application/json", on_click="ignore")


@st.fragment
def render_report() -> None:
    try:
        products = ConfigLoader.get_enabled_products(strict=True)
        if not products:
            raise ValueError("No products")
        format_product = get_product_label_formatter()
    except (KeyError, ValueError, TypeError, OSError, RuntimeError):
        st.session_state.pop(_STATE, None)
        st.error("暂时无法加载产品清单，请稍后重试。")
        return
    left, middle, right = st.columns(3)
    product = left.selectbox("产品型号", [None, *products], key="concentration_product",
                             format_func=lambda p: format_product(p) if p else "全部启用产品")
    module = middle.selectbox("监控模块", ["SPC", "AOI_TT", "AOI_RS", "Q-Time"], key="concentration_module")
    factory = right.selectbox("厂别", ["ARRAY", "OLED", "TP"], key="concentration_factory")
    raw = st.text_area("Sheet ID", placeholder="粘贴 11 位片号，用换行、逗号或空格分隔",
                       key="concentration_ids", max_chars=20000)
    ids = list(dict.fromkeys(s for s in re.split(r"[\s,，]+", raw) if s))
    ready = 0 < len(ids) <= 1000 and all(re.fullmatch(r"[a-zA-Z0-9_-]{11}", s) for s in ids)
    if ids and not ready:
        st.warning("请核对 11 位片号，每次最多可比较 1,000 个不同的片号。")
    payload = dict(product=product, module=module, factory=factory, sheet_ids=ids)
    signature = (products, client.access_revision(), payload)
    state = st.session_state.get(_STATE)
    if state and (signature != state[0] or monotonic() - state[1] >= 300):
        st.session_state.pop(_STATE)
        state = None
    if st.button("查询", type="primary", key="concentration_submit", disabled=not ready):
        st.session_state.pop(_STATE, None)
        st.session_state.pop("concentration_chart", None)
        try:
            with st.spinner(f"正在分析 {len(ids)} 个片号…"):
                data = client.concentration(payload, products)
        except client.QueryError as exc:
            st.error(str(exc))
            return
        state = st.session_state[_STATE] = (signature, monotonic(), data)
    if state is not None:
        try:
            _results(state[2], module)
        except (ValueError, KeyError, IndexError, TypeError, AttributeError):
            st.session_state.pop(_STATE, None)
            st.error("分组结果暂时无法展示，请重新查询。")
