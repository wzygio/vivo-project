"""Present the published event, its evidence and affected input rows together."""
from __future__ import annotations

import json

import streamlit as st

from .inputs import Preview

SECTION = {"id_history": "ID 超规", "trend_history": "趋势关联"}
SOURCE = {"official": "正式记录", "replay": "历史回算", "clue": "材料线索"}
STATUS = {
    "hit": "命中", "no_match": "覆盖范围内未命中", "no_control_limit": "缺少控制限",
    "not_applicable": "不适用", "unavailable": "来源不可用", "partial": "覆盖不完整",
}
REASON = {
    "lot_sheets_empty": "该产品的入库明细中未找到对应片号",
    "lot_sheets_unavailable": "暂时无法读取批片关系",
    "sheet_required": "请补充 Sheet ID", "result_unavailable": "暂时无法取得结果",
    "source_changed": "来源已更新，请重新查询", "no_control_limit": "缺少控制限",
    "membership_unverified": "周期成员未能核实", "sheet_length": "趋势关联需提供 11 位 Sheet ID",
    "batch_unverified": "蒸镀批次待核实", "no_batch_evidence": "缺少蒸镀批次证据",
    "material_unverified": "材料使用批次待核实", "source_incomplete": "来源记录不完整",
    "factory_coverage_incomplete": "部分厂别缺少规格或成员",
    "snapshot_specifications": "按历史规格快照回算",
    "membership_incomplete": "部分日期缺少成员证据",
    "membership_unavailable": "暂无可核实的成员记录",
}


def _value(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def _event_row(event: dict, preview: Preview, batch: str | None) -> dict:
    inputs = []
    for entry in event["matched_inputs"]:
        kind, code = entry["type"], entry["id"]
        numbers = preview.lines[batch, kind, code]
        lines = ", ".join(map(str, dict.fromkeys(numbers)))
        inputs.append(f"{kind.title()} {code}（第 {lines} 行）")
    evidence = []
    for point in event.get("evidence", []):
        observed = f"{point.get('measure', '')} {_value(point.get('value'))}".strip()
        limit = f"{point.get('boundary', '')} {_value(point.get('limit'))}".strip()
        evidence.append(" / ".join(part for part in (observed, limit) if part))
    return {
        "产品": event["product"], "因子": event["factor"], "输入 ID 与行号": "、".join(inputs),
        "关联 Sheet": ", ".join(event.get("matched_sheet_ids") or []),
        "命中对象": _value(event.get("entity_id")), "Glass": ", ".join(event.get("glass_ids") or []),
        "厂别": _value(event.get("factory")), "站点": _value(event.get("step_id")),
        "参数": _value(event.get("parameter")), "时间或周期": _value(event.get("period") or event.get("occurred_at")),
        "判定依据": "、".join(evidence), "事件编号": event["event_id"],
    }


def _coverage(result: dict) -> None:
    rows = []
    for entry in result["coverage"]:
        status = entry["status"]
        reason = entry.get("reason")
        windows = entry.get("windows") or []
        gaps = entry.get("gaps") or []
        rows.append({
            "产品": entry["product"], "查询项": SECTION[entry["section"]], "因子": entry["factor"],
            "状态": STATUS.get(status, "待核实"),
            "说明": REASON.get(reason, "证据不足，需核实来源" if reason else ""),
            "覆盖区间": "、".join(" 至 ".join(map(str, w)) if isinstance(w, list) else _value(w)
                               for w in windows),
            "覆盖缺口": "、".join(" 至 ".join(map(str, w)) for w in gaps),
        })
    if rows:
        with st.expander("各因子覆盖情况", expanded=not result["meta"]["complete"]):
            st.dataframe(rows, hide_index=True, width="stretch")


def _matches(result: dict, preview: Preview) -> None:
    meta = result["meta"]
    search = st.text_input(
        "在明细中查找", placeholder="输入 ID、站点、产品或参数，仅筛选下方明细",
        key=f"quality_trace_find_{meta['product']}_{meta['query_id']}",
    ).strip().casefold()
    shown = 0
    for step, name in SECTION.items():
        for source, title in SOURCE.items():
            rows = []
            for event in result["matches"]:
                if event["section"] != step or event["source"] != source:
                    continue
                row = _event_row(event, preview, meta["product"])
                if not search or any(search in row[k].casefold() for k in
                                     ("产品", "输入 ID 与行号", "关联 Sheet", "命中对象", "Glass", "站点", "参数")):
                    rows.append(row)
            if rows:
                shown += len(rows)
                st.markdown(f"**{name} · {title}**　{len(rows)} 条")
                st.dataframe(rows, hide_index=True, width="stretch")
    if not shown:
        st.info("当前筛选未找到匹配明细。")


def _lot_sheets(mappings: dict, lots: list[str]) -> None:
    unavailable = [product for product, mapping in mappings.items() if mapping is None]
    if unavailable:
        st.warning("以下产品暂时无法读取批片关系，片级追溯可能不完整。" + "、".join(unavailable))
    rows = [
        {"产品": product, "Lot ID": lot, "Sheet 数": len(sheets), "Sheet ID": "、".join(sheets)}
        for product, mapping in mappings.items() for lot, sheets in (mapping or {}).items()
    ]
    resolved = {row["Lot ID"] for row in rows}
    count = sum(row["Sheet 数"] for row in rows)
    st.caption(f"已为 {len(resolved)} / {len(lots)} 个 Lot 关联 {count} 个 Sheet，按产品分别统计。")
    missing = [lot for lot in lots if lot not in resolved]
    if missing:
        st.warning("以下批号在可读取的入库明细中未找到片号，无法进行片级追溯。"
                   "可核对批号或切换到 Sheet ID 查询。")
        st.text("、".join(missing))
    if rows:
        with st.expander("查看 Lot 与 Sheet 对照表"):
            st.dataframe(rows, hide_index=True, width="stretch")


def render(result: dict, preview: Preview) -> None:
    meta, summary = result["meta"], result["summary"]
    product = meta["product"]
    title = product or "全部启用产品"
    st.subheader(f"{title} · 追溯结果")
    if not product:
        st.caption("查询产品　" + "、".join(meta["products"]))
    st.caption("追溯模块　" + "、".join(meta["modules"]))
    if not meta["complete"] or meta["failed_sources"]:
        st.warning("部分来源不可用或证据不完整。请核对各因子覆盖情况。")
    if result.get("lot_sheets"):
        _lot_sheets(result["lot_sheets"], preview.groups[product]["lot_ids"])
    submitted, matched, events = st.columns(3)
    submitted.metric("查询 ID", summary["input_count"])
    matched.metric("命中 ID", summary["matched_count"])
    events.metric("关联事件", summary["event_count"])
    totals = [
        {"查询项": SECTION[key], "命中 ID": counts["matched_count"], "正式记录": counts["official"],
         "历史回算": counts["replay"], "材料线索": counts["clue"]}
        for key, counts in summary["by_section"].items()
    ]
    if totals:
        st.dataframe(totals, hide_index=True, width="stretch")
    _coverage(result)
    if result["matches"]:
        if "trend_history" in meta["sections"]:
            st.caption("趋势关联仅说明对应周期或批次存在异常，不能据此断定单片超规或缺陷原因。")
        _matches(result, preview)
    elif meta["complete"] and any(c["status"] == "no_match" for c in result["coverage"]):
        st.info("可查范围内未命中。")
    else:
        st.info("暂无可展示的明细，请核对查询对象及覆盖情况。")
    st.caption(f"查询编号 {meta['query_id']}　版本 {meta['version']}　"
               f"共 {meta['pages']} 页　用时 {meta['elapsed_ms'] / 1000:.2f} 秒")
    input_rows = [
        {"type": kind, "id": value, "rows": list(dict.fromkeys(lines))}
        for (batch, kind, value), lines in preview.lines.items() if batch == product
    ]
    st.download_button(
        "下载本次查询 JSON",
        data=json.dumps({**result, "input_rows": input_rows}, ensure_ascii=False, indent=2).encode("utf-8"),
        file_name=f"{title}_追溯结果.json", mime="application/json",
        key=f"quality_trace_json_{product}_{meta['query_id']}", on_click="ignore",
        help="包含本次查询的输入行号、全部明细和覆盖说明，不受页面查找条件影响。",
    )
