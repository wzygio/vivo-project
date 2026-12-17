"""Portable authenticated selection and report client. Standard library only."""
import argparse
from http.client import HTTPException
import json
from pathlib import Path
import re
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

if __package__:
    from .draw_report import render_report, summary
else:
    # Isolated Python (-I) omits the script directory from the import path.
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from draw_report import render_report, summary

ENV_FILE = Path(__file__).resolve().parents[1] / ".env"
DEFAULT_ROOT = "http://10.72.26.31:8890"
MODULES = ("SPC", "AOI_TT", "AOI_RS", "Q-Time")
FACTORIES = ("ARRAY", "OLED", "TP")


class QueryError(ValueError):
    """Only fixed, safe messages reach the terminal."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def access() -> tuple[str, str]:
    """Read the two settings from this distribution only, without loading other secrets."""
    try:
        lines = ENV_FILE.read_text(encoding="utf-8-sig").splitlines()
    except (OSError, UnicodeError):
        raise QueryError("请在 SKILL.md 同目录将 .env.example 复制为 .env，使用 UTF-8 保存。") from None
    settings = {}
    for index, raw in enumerate(lines, 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, value = line.partition("=")
        name, value = name.strip(), value.strip()
        if not sep or name not in ("API_URL", "API_KEY") or name in settings:
            raise QueryError(f"请检查 Skill .env 第 {index} 行的配置名或重复项。")
        if value.startswith(("'", '"')):
            value, end, comment = value[1:].partition(value[0])
            if not end or (comment.strip() and not comment.strip().startswith("#")):
                raise QueryError(f"请检查 Skill .env 第 {index} 行的引号。")
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0]
        settings[name] = value.strip()

    base = settings.get("API_URL", DEFAULT_ROOT).rstrip("/")
    key = settings.get("API_KEY", "")
    try:
        parsed = urlsplit(base)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.path
                or parsed.username is not None or parsed.port == 0 or "?" in base or "#" in base
                or any(not ch.isprintable() or ch.isspace() for ch in base)):
            raise ValueError()
    except ValueError:
        raise QueryError("请检查 Skill .env 中的 API_URL，填写可信 API 根地址。") from None
    if not key or not key.isascii() or not key.isprintable() or len(key) > 1024:
        raise QueryError("请在 SKILL.md 同目录的 .env 中填写有效的 API_KEY。")
    return base, key


def request(route: str, payload: dict) -> dict:
    base, key = access()
    url = base + "/api/v1/" + route
    body = None
    if route == "yield-traces":
        url += "?" + urlencode(payload)
    else:
        body = json.dumps(payload, allow_nan=False).encode()
    req = Request(url, data=body, headers={"X-API-Key": key, "Content-Type": "application/json"})
    try:
        with build_opener(ProxyHandler({}), NoRedirect()).open(req, timeout=120) as response:
            if response.status != 200:
                raise QueryError("查询未完成。")
            return json.loads(response.read())
    except HTTPError as exc:
        exc.close()
        raise QueryError(f"查询失败（HTTP {exc.code}），请核对权限、范围和数据可用性。") from None
    except (HTTPException, OSError, UnicodeError):
        raise QueryError("连接失败或超时，请检查内网连接和 Skill .env 中的 API_URL。") from None


def select(sheets: list[str]) -> list[str]:
    unique = list(dict.fromkeys(sheets))
    if not 1 <= len(unique) <= 1000 or not all(re.fullmatch("[0-9a-zA-Z_-]{11}", s) for s in unique):
        raise QueryError("每个产品需 1 至 1000 个不同的 11 位片号。请限定范围，拆批会改变对照组。")
    return unique


def public_trace(event: dict, filters: dict) -> dict:
    """Keep only the published Yield fields needed to audit selection and redraw the report."""
    if any(event.get(name) != filters[name] for name in ("product", "kind", "defect_group", "defect_desc")
           if name in filters) or ("defect_desc" in filters and event["level"] != "code"):
        raise QueryError("入库预警与请求的筛选范围不符。")
    trace = {name: event[name] for name in ("product", "factory", "kind", "iso_week", "level",
                                             "defect_group", "defect_desc", "rate")}
    trace.update({name: event.get(name) for name in ("warehousing_date", "spec_limit", "previous_rate")})
    rules = event.get("rules", [])
    if not isinstance(rules, list) or not all(isinstance(rule, str) for rule in rules):
        raise QueryError("入库预警规则不可用。")
    lots = []
    for lot in event["lots"]:
        key, sheets, selection = lot["lot_id"], lot["sheet_ids"], lot["selection"]
        if (not isinstance(key, str) or not key.strip() or not isinstance(sheets, list)
                or selection not in ("positive", "concentrated", "none")
                or (selection == "none") != (not sheets)):
            raise QueryError("入库选片不可用。")
        lots.append(dict(lot_id=key, sheet_ids=sheets, selection=selection))
    return dict(trace, rules=rules, lots=lots)


def from_yield(fetch, filters: dict) -> tuple[dict, dict]:
    """Preserve per-alert membership. Deduplicate only the downstream selection."""
    ids, cursors = {}, set()
    source = dict(yield_filters=filters, yield_complete=True, failed_sources=[], traces=[])
    params = dict(filters, limit=500)
    while True:
        page = fetch("yield-traces", params)
        meta = page["meta"]
        window = [meta["period_start"], meta["period_end_exclusive"]]
        if source.setdefault("period", window) != window or len(page["data"]) != meta["returned_count"]:
            raise QueryError("入库分页结果不一致。")
        source.setdefault("yield_read_at", meta.get("read_at"))
        if meta["complete"] is not True or meta["failed_sources"]:
            source["yield_complete"] = False
        for failure in meta["failed_sources"]:
            failed = dict(product=failure["product"], kind=failure["kind"])
            if failed not in source["failed_sources"]:
                source["failed_sources"].append(failed)
        for event in page["data"]:
            trace = public_trace(event, filters)
            source["traces"].append(trace)
            if not trace["lots"]:
                source["yield_complete"] = False
            for lot in trace["lots"]:
                if lot["sheet_ids"]:
                    ids.setdefault(trace["product"], []).extend(lot["sheet_ids"])
        cursor = meta["next_cursor"]
        if meta["has_more"] != bool(cursor) or (cursor and (cursor in cursors or not page["data"])):
            raise QueryError("入库分页未完成。")
        if not cursor:
            return {p: select(s) for p, s in ids.items()}, source
        cursors.add(cursor)
        params["cursor"] = cursor


def collect(args) -> dict:
    filters = {k: getattr(args, k).strip() for k in
               ("product", "kind", "start_date", "end_date", "defect_group", "defect_desc")
               if getattr(args, k) is not None}
    if any(not value for value in filters.values()):
        raise QueryError("筛选条件不能为空。")
    source = {}
    if args.from_yield:
        targets, source = from_yield(request, filters)
    else:
        if filters.keys() - {"product"}:
            raise QueryError("入库条件仅用于 --from-yield。")
        targets = {filters.get("product"): select(args.sheet_id)}
    result = dict(source, input_count=0, complete=source.get("yield_complete", True), coverage=[], series=[])
    for product, sheets in targets.items():
        data = request("quality-traces/concentration", dict(
            product=product, sheet_ids=sheets, module=args.module, factory=args.factory))
        if not data["coverage"] or data["input_count"] != len(sheets):
            raise QueryError("查询覆盖与请求不符。")
        for item in [*data["series"], *data["coverage"]]:
            if (product and item["product"] != product or args.module and item["module"] != args.module
                    or args.factory and item["factory"] != args.factory):
                raise QueryError("返回范围与请求不符。")
        result["input_count"] += len(sheets)
        result["complete"] &= data["complete"] is True
        result["coverage"].extend(data["coverage"])
        result["series"].extend(data["series"])
    result["series"].sort(key=lambda s: not any(g["decision"] == "concentrated" for g in s["groups"]))
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="查询选片集中性并输出 JSON 和离线图表")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--sheet-id", action="append", help="11 位片号，可重复")
    source.add_argument("--from-yield", action="store_true")
    parser.add_argument("--product")
    parser.add_argument("--module", choices=MODULES)
    parser.add_argument("--factory", choices=FACTORIES)
    parser.add_argument("--kind", choices=("lot", "trend"))
    parser.add_argument("--start-date")
    parser.add_argument("--end-date")
    parser.add_argument("--defect-group")
    parser.add_argument("--defect-desc", help="按入库缺陷名称精确匹配，仅返回 Code 级预警")
    parser.add_argument("--output", type=Path, required=True, help="新建报告目录")
    args = parser.parse_args()
    if not args.sheet_id and not args.from_yield:
        if args.defect_desc is None:
            parser.error("请指定 --sheet-id 或 --from-yield。")
        args.from_yield = True
    try:
        if args.output.exists():
            raise QueryError("输出目录已存在，请指定新目录。")
        result = collect(args)
        html = render_report(result)
        data = json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2)
        args.output.mkdir(parents=True)
        (args.output / "concentration.json").write_text(data, encoding="utf-8")
        (args.output / "report.html").write_text(html, encoding="utf-8")
        print(summary(result))
        return 0 if result["complete"] else 2
    except QueryError as exc:
        print(str(exc), file=sys.stderr)
    except (OSError, HTTPException, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        print("未能完成查询或生成报告，请检查输入、接口及输出位置。", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
