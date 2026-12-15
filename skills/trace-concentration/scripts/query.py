"""Portable authenticated selection and report client. Standard library only."""
import argparse
from http.client import HTTPException
import json
import os
from pathlib import Path
import re
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from draw_report import render_report

MODULES = ("SPC", "AOI_TT", "AOI_RS", "Q-Time")
FACTORIES = ("ARRAY", "OLED", "TP")


class QueryError(ValueError):
    """Only fixed, safe messages reach the terminal."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def request(route: str, payload: dict) -> dict:
    base = os.getenv("VIVO_TRACE_API_URL", "").strip().rstrip("/")
    key = os.getenv("VIVO_TRACE_API_KEY", "").strip()
    parsed = urlsplit(base)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.path
            or parsed.username is not None or parsed.query or parsed.fragment or not key
            or not key.isascii() or not key.isprintable() or len(key) > 1024):
        raise QueryError("请配置可信的 VIVO_TRACE_API_URL 和配套的 VIVO_TRACE_API_KEY。")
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


def select(sheets: list[str]) -> list[str]:
    unique = list(dict.fromkeys(sheets))
    if not 1 <= len(unique) <= 1000 or not all(re.fullmatch("[0-9a-zA-Z_-]{11}", s) for s in unique):
        raise QueryError("每个产品需 1 至 1000 个不同的 11 位片号。请限定范围，拆批会改变对照组。")
    return unique


def from_yield(fetch, filters: dict) -> tuple[dict, bool]:
    ids, cursors = {}, set()
    complete, period = True, None
    params = dict(filters, limit=500)
    while True:
        page = fetch("yield-traces", params)
        meta = page["meta"]
        window = (meta["period_start"], meta["period_end_exclusive"])
        if (period and period != window) or len(page["data"]) != meta["returned_count"]:
            raise QueryError("入库分页结果不一致。")
        period = window
        complete &= meta["complete"] is True and not meta["failed_sources"]
        for event in page["data"]:
            product = event["product"]
            if filters.get("product") and filters["product"] != product:
                raise QueryError("入库产品与请求不符。")
            if not event["lots"]:
                complete = False
            for lot in event["lots"]:
                sheets = lot["sheet_ids"]
                if not isinstance(sheets, list):
                    raise QueryError("入库选片不可用。")
                if sheets:
                    ids.setdefault(product, []).extend(sheets)
                else:
                    complete = False
        cursor = meta["next_cursor"]
        if meta["has_more"] != bool(cursor) or (cursor and (cursor in cursors or not page["data"])):
            raise QueryError("入库分页未完成。")
        if not cursor:
            return {p: select(s) for p, s in ids.items()}, complete
        cursors.add(cursor)
        params["cursor"] = cursor


def collect(args) -> dict:
    filters = {k: getattr(args, k) for k in ("product","kind","start_date","end_date","defect_group")
               if getattr(args, k)}
    if args.from_yield:
        targets, complete = from_yield(request, filters)
    else:
        if filters.keys() - {"product"}:
            raise QueryError("入库条件仅用于 --from-yield。")
        targets, complete = {args.product: select(args.sheet_id)}, True
    result = dict(input_count=0, complete=complete, coverage=[], series=[])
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
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--sheet-id", action="append", help="11 位片号，可重复")
    source.add_argument("--from-yield", action="store_true")
    parser.add_argument("--product")
    parser.add_argument("--module", choices=MODULES)
    parser.add_argument("--factory", choices=FACTORIES)
    parser.add_argument("--kind", choices=("lot", "trend"))
    parser.add_argument("--start-date")
    parser.add_argument("--end-date")
    parser.add_argument("--defect-group")
    parser.add_argument("--output", type=Path, required=True, help="新建报告目录")
    args = parser.parse_args()
    try:
        if args.output.exists():
            raise QueryError("输出目录已存在，请指定新目录。")
        result = collect(args)
        html = render_report(result)
        data = json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2)
        args.output.mkdir(parents=True)
        (args.output / "concentration.json").write_text(data, encoding="utf-8")
        (args.output / "report.html").write_text(html, encoding="utf-8")
        print(f"输入 {result['input_count']} 片，生成 {len(result['series'])} 项对比。"
              + ("查询覆盖不完整。" if not result["complete"] else ""))
        return 0 if result["complete"] else 2
    except QueryError as exc:
        print(str(exc), file=sys.stderr)
    except (OSError, HTTPException, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        print("未能完成查询或生成报告，请检查输入、接口及输出位置。", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
