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


def summary(data: dict) -> str:
    """The same plain-text summary is used in the file and both CLI entry points."""
    prefix = "查询覆盖完整。" if data["complete"] else "部分结果，查询覆盖不完整。"
    if not data["input_count"]:
        return ("" if data["complete"] else prefix) + "未取得选片，未执行集中性查询。"
    counts = Counter(g["decision"] for s in data["series"] for g in s["groups"])
    text = prefix + f'输入 {int(data["input_count"])} 片，共 {len(data["series"])} 项对比。'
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
</style><header id="top"><h1>集中性分析</h1><p>{message}</p>
<details{' open' if not data['complete'] or len(data['coverage']) <= 5 else ''}><summary>查询覆盖范围</summary>
<ul>{coverage or '<li>未执行集中性查询。</li>'}</ul></details>
{highlights(items)}<p>{notes}</p></header>{charts}</html>"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        data = json.loads(args.input.read_text(encoding="utf-8-sig"))
        report = render_report(data)
        with args.output.open("x", encoding="utf-8") as target:
            target.write(report)
        print(summary(data))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        print("未能生成报告，请核对分组 JSON 和新文件路径。", file=sys.stderr)
        raise SystemExit(1)
