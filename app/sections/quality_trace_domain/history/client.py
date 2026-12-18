"""Authenticated HTTP transport for the report. Never expands or resolves IDs."""
from __future__ import annotations

from hashlib import sha256
import os
from time import monotonic
from urllib.parse import urlsplit

import requests

_STATUS = {
    401: "当前无法验证查询权限，请联系报表维护人员。",
    403: "追溯服务拒绝了请求，请联系报表维护人员。",
    410: "查询结果已过期，请重新查询。",
    413: "结果过大，请减少查询的 ID 数量并分批提交。",
    422: "查询条件无效或结果版本已变化，请检查输入后重新查询。",
    429: "查询繁忙，请稍后重试。",
    503: "所选来源暂时无法提供结果，请稍后重试。",
}
_UNAVAILABLE = "追溯服务暂不可用，请稍后重试。"
_INVALID = "未能取得一致的完整明细，请重新查询。"


class QueryError(RuntimeError):
    """Only safe messages are displayed, never raw responses or headers."""


def _config() -> tuple[str, str]:
    # Explicit settings form a pair. Never send the project key to a configured URL.
    if "VIVO_TRACE_API_URL" in os.environ or "VIVO_TRACE_API_KEY" in os.environ:
        return (os.getenv("VIVO_TRACE_API_URL", "").strip().rstrip("/"),
                os.getenv("VIVO_TRACE_API_KEY", "").strip())

    from api.anomaly.anomaly_api_service import local_client_url

    key = os.getenv("API_KEY", "").strip()
    endpoint = local_client_url(sha256(key.encode()).hexdigest()) if key else ""
    return (endpoint, key) if endpoint else ("", "")


def access_revision() -> bytes:
    """Invalidate this session's results when the endpoint or credentials rotate."""
    return sha256("\0".join(_config()).encode()).digest()


def _read(session: requests.Session, payload: dict, route: str = "query") -> dict:
    endpoint, key = _config()
    parsed = urlsplit(endpoint)
    if (not key or parsed.scheme not in ("http", "https") or not parsed.hostname
            or parsed.username is not None or parsed.query or parsed.fragment):
        raise QueryError("无法确认追溯服务地址或查询凭证，请联系报表维护人员。")
    response = session.post(
        f"{endpoint}/api/v1/quality-traces/{route}", json=payload, headers={"X-API-Key": key},
        timeout=(5, 110), allow_redirects=False,
    )
    if route == "concentration" and response.status_code == 413:
        raise QueryError("结果过大，请限定产品后重试。")
    if response.status_code != 200:
        raise QueryError(_STATUS.get(response.status_code, _UNAVAILABLE))
    return response.json()


def concentration(payload: dict, products: list[str]) -> dict:
    from api.quality_trace.concentration import Analysis
    try:
        with requests.Session() as session:
            session.trust_env = False
            data = Analysis.model_validate(_read(session, payload, "concentration"))
        selected = [payload["product"]] if payload["product"] else products
        lots = payload.get("lot_ids")
        if (data.input_count != len(lots or payload["sheet_ids"])
                or bool(lots) != bool(data.lot_summary)
                or (data.lot_summary and (set(data.lot_summary.sheets_by_product) != set(selected)
                                          or data.lot_summary.resolved_lots > data.input_count))
                or {row.product for row in data.coverage} != set(selected)
                or any(row.product not in selected or row.module != payload["module"]
                       or row.factory != payload["factory"] for row in (*data.series, *data.coverage))):
            raise QueryError(_INVALID)
        return data.model_dump(mode="json")
    except requests.RequestException as exc:
        raise QueryError(_UNAVAILABLE) from exc
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        raise QueryError(_INVALID) from exc


def _scope(meta: dict, payload: dict) -> tuple[list[str], list[str], list[str]]:
    """Defaults are resolved by the API. Explicit filters must match on every page."""
    products, sections, modules = meta["products"], meta["sections"], meta["modules"]
    for values in (products, sections, modules):
        if not isinstance(values, list) or not values or not all(isinstance(v, str) and v for v in values):
            raise QueryError(_INVALID)
    if meta["product"] != payload.get("product") or (meta["product"] and products != [meta["product"]]):
        raise QueryError(_INVALID)
    for field in ("sections", "modules"):
        if field in payload and set(meta[field]) != set(payload[field]):
            raise QueryError(_INVALID)
    return products, sections, modules


def _collect(session: requests.Session, payload: dict) -> dict:
    started = monotonic()
    submitted = {(kind, i) for kind in ("sheet", "lot") for i in payload[f"{kind}_ids"]}
    matches = []
    seen = set()
    events = set()
    first = None
    while True:
        page = _read(session, payload)
        meta = page["meta"]
        summary = page["summary"]
        cursor = meta["next_cursor"]
        products, sections, modules = _scope(meta, payload)
        mappings = page.get("lot_sheets", {})
        if payload.get("expand_lots"):
            if set(mappings) != set(products) or any(
                mapping is not None and not set(mapping) <= set(payload["lot_ids"])
                for mapping in mappings.values()
            ):
                raise QueryError(_INVALID)
        identity = (products, sections, modules, meta["query_id"], meta["version"],
                    meta["complete"], meta["failed_sources"], summary, page["coverage"], mappings)
        if first is None:
            first = identity
        if (identity != first
                or any(c["product"] not in products or c["section"] not in sections for c in page["coverage"])
                or len(page["matches"]) != meta["returned_count"]
                or bool(cursor) != meta["has_more"] or cursor in seen
                or summary["input_count"] != len(submitted)):
            raise QueryError(_INVALID)
        for item in page["matches"]:
            inputs = {(i["type"], i["id"]) for i in item["matched_inputs"]}
            event = item["product"], item["event_id"]
            if (item["product"] not in products or item["section"] not in sections
                    or event in events or not inputs or not inputs <= submitted
                    or item["source"] not in ("official", "replay", "clue")):
                raise QueryError(_INVALID)
            events.add(event)
            matches.append(item)
        if not cursor:
            break
        if not page["matches"] or len(matches) >= summary["event_count"]:
            raise QueryError(_INVALID)
        seen.add(cursor)
        payload = {**payload, "cursor": cursor}
    if len(matches) != summary["event_count"]:
        raise QueryError(_INVALID)
    return {
        "meta": {**meta, "returned_count": len(matches), "pages": len(seen) + 1,
                 "elapsed_ms": round(1000 * (monotonic() - started))},
        "summary": summary, "coverage": page["coverage"], "matches": matches, "lot_sheets": mappings,
    }


def query(product: str | None, ids: dict[str, list[str]], sections: list[str],
          modules: list[str] | None = None) -> dict:
    """Return an all-pages response, including explicit source coverage gaps."""
    payload = {**ids, "limit": 200}
    if ids["lot_ids"]:
        if ids["sheet_ids"]:
            raise QueryError("每次只能选择一种查询对象。")
        payload["expand_lots"] = True
    if product is not None:
        payload["product"] = product
    if sections:
        payload["sections"] = sections
    if modules:
        payload["modules"] = modules
    try:
        with requests.Session() as session:
            session.trust_env = False
            return _collect(session, payload)
    except requests.RequestException as exc:
        raise QueryError(_UNAVAILABLE) from exc
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        raise QueryError(_INVALID) from exc
