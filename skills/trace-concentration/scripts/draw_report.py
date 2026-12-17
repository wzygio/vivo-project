"""Render portable, script-free, offline SVG and HTML from a concentration response."""
import argparse
from collections import Counter
from html import escape
import json
import math
from operator import itemgetter
from pathlib import Path
import sys

VERDICT = {"concentrated": "集中", "not_concentrated": "未见集中", "insufficient": "证据不足"}
DIMENSION = {"week": "过货周", "day": "过货日", "chamber": "腔室"}
STATUS = {"partial": "覆盖不完整", "unavailable": "暂不可用", "no_match": "无匹配", "ok": "已查询"}
COLORS = ("#234a89", "#973e77")
SCOPE = itemgetter("product", "module", "factory")
YIELD_KIND = {"lot": "Lot 超规", "trend": "趋势超规"}
SELECTION = {"concentrated": "集中片", "positive": "正良损片", "none": "未选片"}


def summary(data: dict) -> str:
    """The same plain-text summary is used in the file and both CLI entry points."""
    prefix = "查询覆盖完整。" if data["complete"] else "部分结果，查询覆盖不完整。"
    alerts = f'入库预警 {len(data["traces"])} 条。' if "traces" in data else ""
    if not data["input_count"]:
        return ("" if data["complete"] else prefix) + alerts + "未取得选片，未执行集中性查询。"
    counts = Counter(g["decision"] for s in data["series"] for g in s["groups"])
    text = prefix + alerts + f'输入 {int(data["input_count"])} 片，共 {len(data["series"])} 项对比。'
    if not counts:
        text += "无匹配分组。" if data["complete"] else "当前可用结果中没有分组。"
    elif not counts["concentrated"] and not counts["not_concentrated"]:
        text += f'全部 {counts["insufficient"]} 组证据不足，无法判定集中性。'
    elif not counts["concentrated"]:
        text += f'{counts["not_concentrated"]} 个可判定组未见集中。'
        if counts["insufficient"]:
            text += f'另有 {counts["insufficient"]} 组证据不足。'
    else:
        text += "，".join(f"{label} {counts[key]} 组" for key, label in VERDICT.items()) + "。"
    if any(c["module"] == "Q-Time" for c in data["coverage"]):
        text += "Q-Time 仅提供批次线索。"
    return text + "集中性仅作排查线索。"


def ordered_series(items: list[dict]) -> list[dict]:
    """Keep links, tables and charts in the same order across equivalent responses."""
    def key(item: dict) -> tuple:
        hit = any(g["decision"] == "concentrated" for g in item["groups"])
        return (not hit, SCOPE(item), item["step_id"], item["parameter"], item["dimension"], item["period"])

    return [dict(item, groups=sorted(item["groups"], key=itemgetter("label")))
            for item in sorted(items, key=key)]


def number(value: float | None) -> str:
    if value is None:
        return "—"
    if not math.isfinite(value):
        raise ValueError("Invalid metric")
    return f"{value:.3f}"


def svg(item: dict, lines: list[tuple[str, str]]) -> str:
    groups = item["groups"]
    width = max(780, len(groups) * 108 + 150)
    spacing = (width - 150) / len(groups)
    peak = 4 * math.ceil(max(1, max(int(g["count"]) for g in groups)) / 4)
    values = [float(g[k]) for g in groups for k, _ in lines if g[k] is not None]
    low, high = min([0, *values]), max([0, *values])
    high = high if high > low else low + 1
    result = [f'<svg role="img" aria-label="过货数与指标" width="{width}" height="335" '
              f'viewBox="0 0 {width} 335" xmlns="http://www.w3.org/2000/svg">']
    for tick in range(5):
        y = 248 - 52 * tick
        result += [f'<path d="M65,{y} H{width-85}" stroke="#dbe3eb"/>',
                   f'<text x="31" y="{y+4}">{peak*tick/4:g}</text>',
                   f'<text x="{width-44}" y="{y+4}">{low+(high-low)*tick/4:.3g}</text>']
    for i, g in enumerate(groups):
        x = 65 + (i + .5) * spacing
        h = int(g["count"]) * 208 / peak
        color = "#e5834e" if g["decision"] == "concentrated" else "#87bfcb"
        label = escape(g["label"])
        result += [f'<rect x="{x-26}" y="{248-h}" width="52" height="{h}" fill="{color}"/>',
                   f'<text x="{x}" y="{237-h}">{int(g["count"])}</text>',
                   f'<text transform="translate({x},270) rotate(-22)">{label}</text>']
    for (key, label), color in zip(lines, COLORS):
        dash = ' stroke-dasharray="6 5"' if key == "cpm" else ""
        radius = 3 if key == "cpm" else 5
        previous = None
        for i, g in enumerate(groups):
            if g[key] is None:
                previous = None
                continue
            x = 65 + (i + .5) * spacing
            y = 248 - (g[key] - low) * 208 / (high - low)
            if previous:
                result.append(f'<path d="M{previous} L{x},{y}" stroke="{color}"{dash} stroke-width="2.5"/>')
            result.append(f'<circle cx="{x}" cy="{y}" r="{radius}" fill="{color}">'
                          f'<title>{escape(label)} {number(g[key])}</title></circle>')
            previous = f"{x},{y}"
    return "".join(result) + "</svg>"


def title_for(item: dict) -> str:
    return " · ".join(escape(v) for v in (item["product"], item["factory"], item["module"],
                      item["step_id"], item["parameter"], DIMENSION[item["dimension"]], item["period"]) if v)


def section(item: dict, index: int) -> str:
    module = item["module"]
    lines = [("cpk","CPK"), ("cpm","CPM")] if module == "SPC" else [
        ("value", "规格占用率 (%)" if module == "Q-Time" else "平均缺陷数")]
    title = title_for(item)
    rows = []
    for g in item["groups"]:
        cells = [escape(g["label"]), str(int(g["count"])), f'{g["share"]:.1%}',
                 *[number(g[key]) for key, _ in lines], number(g["baseline"]), VERDICT[g["decision"]]]
        rows.append("<tr>" + "".join(f"<td>{cell}</td>" for cell in cells) + "</tr>")
    legend = "　".join(f'<b style="color:{color}">● {label}</b>'
                      for (_, label), color in zip(lines, COLORS))
    metrics = "".join(f"<th>{label}</th>" for _, label in lines)
    hit = any(g["decision"] == "concentrated" for g in item["groups"])
    marker = "集中 · " if hit else ""
    return (f'<section id="s{index}"><h2>{marker}{title}</h2>左轴　过货数 ({escape(item["unit"])})　　右轴　{legend}'
            f'<div>{svg(item, lines)}<table><tr><th>分组</th><th>过货数</th><th>占比</th>{metrics}'
            f'<th>其他组加权均值</th><th>判定</th></tr>{"".join(rows)}</table></div>'
            '<a href="#top">返回概览 ↑</a></section>')


def highlights(items: list[dict]) -> str:
    rows = [
        f'<tr><td><a href="#s{i}">{title_for(item)}</a></td><td>{escape(g["label"])}</td>'
        f'<td>{int(g["count"])} {escape(item["unit"])}</td><td>{g["share"]:.1%}</td>'
        f'<td>{number(g["value"])}</td><td>{number(g["baseline"])}</td></tr>'
        for i, item in enumerate(items) for g in item["groups"] if g["decision"] == "concentrated"
    ]
    if rows:
        return ('<h2>集中组速查</h2><div><table><tr><th>点击查看图表</th><th>分组</th><th>过货数</th>'
                '<th>占比</th><th>指标</th><th>其他组加权均值</th></tr>' + "".join(rows) + '</table></div>')
    return "<h2>集中组速查</h2><p>本次结果中没有标记为集中的分组。</p>"


def percent(value: float | None) -> str:
    if value is None:
        return "—"
    if not math.isfinite(value):
        raise ValueError("Invalid defect rate")
    return f"{value * 100:.6f}".rstrip("0").rstrip(".") + "%"


def yield_alert(index: int, event: dict) -> str:
    kind = event["kind"]
    heading = " · ".join(escape(text) for text in (
        event["product"], event["factory"], event["iso_week"], YIELD_KIND[kind]))
    defect = escape(event["defect_group"]) + " / " + escape(event["defect_desc"] or "分组级")
    metrics = f'不良率 {percent(event["rate"])}'
    if kind == "lot":
        metrics += f'　规格上限 {percent(event["spec_limit"])}　入库日 {escape(event["warehousing_date"] or "—")}'
    else:
        metrics += f'　上周不良率 {percent(event["previous_rate"])}'
        if event["rules"]:
            metrics += "　触发规则 " + "、".join(escape(rule) for rule in event["rules"])
    rows = []
    for lot in event["lots"]:
        ids = "、".join(escape(sheet) for sheet in lot["sheet_ids"]) or "—"
        rows.append(f'<tr><td>{escape(lot["lot_id"])}</td><td>{SELECTION[lot["selection"]]}</td>'
                    f'<td>{len(lot["sheet_ids"])}</td><td class="ids">{ids}</td></tr>')
    table = ('<div><table><tr><th>Lot ID</th><th>选片方式</th><th>片数</th><th>Sheet ID</th></tr>'
             + "".join(rows) + "</table></div>") if rows else "<strong>该条预警没有 Lot 清单。</strong>"
    return (f'<details class="alert"{" open" if index == 1 else ""}><summary>'
            f'{index:03d} · {heading} · {defect} · {len(rows)} 个 Lot</summary>'
            f'<p>{metrics}</p>{table}</details>')


def yield_section(data: dict) -> str:
    if "traces" not in data:
        return ""
    start, end = data["period"]
    parts = ["<h2>入库预警</h2>",
             f'<p>入库范围 {escape(start)} 至 {escape(end)}（不含结束时刻）'
             f'　读取时间 {escape(data["yield_read_at"] or "—")}</p>']
    filters = data["yield_filters"]
    labels = {"product": "产品", "kind": "类型", "defect_group": "缺陷分组", "defect_desc": "缺陷名称"}
    selected = [f"{label} {escape(filters[k])}" for k, label in labels.items() if k in filters]
    if selected:
        parts.append("<p>" + "　".join(selected) + "</p>")
    if not data["yield_complete"]:
        missing = "、".join(f'{escape(f["product"])} · {YIELD_KIND[f["kind"]]}' for f in data["failed_sources"])
        parts.append("<strong>入库取号存在缺口。" + (f"未取得 {missing}。" if missing else "") + "</strong>")
    if not data["traces"]:
        parts.append("<p>该范围没有入库预警。</p>" if data["yield_complete"] else "<p>未取得可用的入库预警。</p>")
    else:
        parts.append("<p>展开预警可查看原始 Lot 和 Sheet ID。同一片可出现在多条预警中，集中性按产品去重后合并分析。</p>")
        parts.extend(yield_alert(i, event) for i, event in enumerate(data["traces"], 1))
    return "".join(parts)


def validate_coverage(data: dict) -> None:
    """Do not turn a broken export into an apparently valid empty or complete report."""
    count, complete = data["input_count"], data["complete"]
    coverage, series = data["coverage"], data["series"]
    if type(complete) is not bool or type(count) is not int or count < 0:
        raise ValueError("Invalid selection")
    if not isinstance(coverage, list) or not isinstance(series, list) or bool(count) != bool(coverage):
        raise ValueError("Missing coverage")
    if complete and any(c["status"] in ("partial", "unavailable") for c in coverage):
        raise ValueError("Inconsistent coverage")
    if "traces" in data:
        selected = {(event["product"], sheet) for event in data["traces"]
                    for lot in event["lots"] for sheet in lot["sheet_ids"]}
        if len(selected) != count or (complete and not data["yield_complete"]):
            raise ValueError("Inconsistent Yield selection")
    scopes = {SCOPE(c) for c in coverage if c["status"] in ("ok", "partial")}
    if any(SCOPE(s) not in scopes or not s["groups"] for s in series):
        raise ValueError("Missing scope or groups")


def render_report(data: dict) -> str:
    validate_coverage(data)
    items = ordered_series(data["series"])
    message = summary(data)
    if not data["complete"]:
        message = f"<strong>{message}</strong>"
    notes = "橙色柱标记过货量较高且指标较差的组。缺值显示为 —。"
    if any(c["module"] == "SPC" for c in data["coverage"]):
        notes += "SPC 按 CPK、CPM 中较低值比较，腔室只在同周内比较。"
    if any(c["module"] == "Q-Time" for c in data["coverage"]):
        notes += "Q-Time 按片号前 9 位关联所有子批，按完整 Lot 计数，无法确认单片等待时间。"
    coverage = "".join(
        f'<li>{escape(c["product"])} · {escape(c["module"])} · {escape(c["factory"])} '
        f'　{STATUS[c["status"]]}　{escape(c["start"] or "—")} 至 {escape(c["end"] or "—")}　'
        f'关联 {int(c["matched_sheets"])} 片</li>' for c in sorted(data["coverage"], key=SCOPE))
    notes += "集中性不能用于认定根因、单片超规或产品合格。"
    charts = "".join(section(item, i) for i, item in enumerate(items))
    return f"""<!doctype html><html lang="zh"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>集中性分析</title><style>
body{{background:#f0f4f7;color:#20364b;font:15px/1.65 system-ui;margin:28px auto;max-width:1120px;padding:0 16px}}
section,header{{background:white;padding:24px;margin:20px 0;border-radius:12px;break-inside:avoid}}
h1,h2{{margin:0 0 12px;overflow-wrap:anywhere}}h2{{font-size:18px}}strong{{color:#a94715}}
div{{overflow:auto}}svg{{display:block;margin:auto}}text{{fill:#485d74;font:12px system-ui;text-anchor:middle}}
table{{width:100%;border-collapse:collapse}}th,td{{border-bottom:1px solid #dbe3eb;padding:8px;white-space:nowrap;text-align:right}}
th{{background:#f2f7fa}}@media print{{svg{{width:100%;height:auto}}div{{overflow:visible}}}}
a{{color:#155c76}}details{{margin:12px 0}}td:first-child,th:first-child{{text-align:left}}
.alert{{border:1px solid #dbe3eb;border-radius:8px;padding:12px}}summary{{cursor:pointer}}
.alert summary{{font-weight:600;overflow-wrap:anywhere}}.alert th:last-child,.alert td.ids{{text-align:left}}
.alert td.ids{{white-space:normal;overflow-wrap:anywhere;font-family:monospace;min-width:12em}}
</style><header id="top"><h1>集中性分析</h1><p>{message}</p>
{yield_section(data)}
<details{' open' if not data['complete'] or len(data['coverage']) <= 5 else ''}><summary>查询覆盖范围</summary>
<ul>{coverage or '<li>未执行集中性查询。</li>'}</ul></details>
{highlights(items)}<p>{notes}</p></header>{charts}</html>"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path, help="新的 HTML 报告文件（.html 或 .htm）")
    args = parser.parse_args()
    if args.output.suffix.lower() not in (".html", ".htm"):
        print("报告仅支持 HTML，请使用 .html 或 .htm 文件名。", file=sys.stderr)
        raise SystemExit(1)
    try:
        data = json.loads(args.input.read_text(encoding="utf-8-sig"))
        report = render_report(data)
        with args.output.open("x", encoding="utf-8") as target:
            target.write(report)
        print(summary(data))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        print("未能生成报告，请核对分组 JSON 和新文件路径。", file=sys.stderr)
        raise SystemExit(1)
