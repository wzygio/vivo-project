"""Render portable, script-free, offline SVG and HTML from a concentration response."""
import argparse
from html import escape
import json
import math
from pathlib import Path

VERDICT = {"concentrated": "集中", "insufficient": "证据不足", "not_concentrated": "未见集中"}
DIMENSION = {"week": "过货周", "day": "过货日", "chamber": "腔室"}
STATUS = {"partial": "覆盖不完整", "unavailable": "暂不可用", "no_match": "无匹配", "ok": "已查询"}
COLORS = ("#234a89", "#973e77")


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
    if items and all(g["decision"] == "insufficient" for s in items for g in s["groups"]):
        return "<strong>没有足够的可比组或有效指标，无法判定集中性。</strong>"
    return ""


def render_report(data: dict) -> str:
    hits = sum(g["decision"] == "concentrated" for item in data["series"] for g in item["groups"])
    message = "" if data["complete"] else "<strong>覆盖不完整，请核对来源与日期。</strong>"
    if any(c["module"] == "Q-Time" for c in data["coverage"]):
        message += "<p>Q-Time 为批次线索，同一 9 位批号的所有子批按完整 Lot 计数，无法确认单片等待时间。</p>"
    coverage = "".join(
        f'<li>{escape(c["product"])} · {escape(c["module"])} · {escape(c["factory"])} '
        f'　{STATUS[c["status"]]}　{escape(c["start"] or "—")} 至 {escape(c["end"] or "—")}　'
        f'关联 {int(c["matched_sheets"])} 片</li>' for c in data["coverage"])
    charts = "".join(section(item, i) for i, item in enumerate(data["series"])) or "<p>当前范围没有匹配的分组。</p>"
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
</style><header id="top"><h1>集中性分析</h1>输入 {int(data['input_count'])} 片 · {len(data['series'])} 项对比 · {hits} 个集中组
<p>橙色柱标记过货量较高且指标较差的组。SPC 按 CPK、CPM 中较低值比较。缺值显示为 —。集中性仅作排查线索。</p>
{message}<details{' open' if not data['complete'] else ''}><summary>查询覆盖范围</summary><ul>{coverage}</ul></details>
{highlights(data["series"])}</header>{charts}</html>"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    report = render_report(json.loads(args.input.read_text(encoding="utf-8-sig")))
    with args.output.open("x", encoding="utf-8") as target:
        target.write(report)
