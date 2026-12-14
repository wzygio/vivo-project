"""Authenticated HTTP transport for the report. Never expands or resolves IDs."""
from __future__ import annotations

from hashlib import sha256
import os
from time import monotonic
from urllib.parse import urlsplit

import requests

_STATUS = {
    401: "当前无法验证查询权限，请联系报表维护人员。",
    403: "当前查询范围未获授权，请调整产品或查询项目。",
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
    return (os.getenv("VIVO_TRACE_API_URL", "").strip().rstrip("/"),
            os.getenv("VIVO_TRACE_API_KEY", "").strip())


def access_revision() -> bytes:
    """Invalidate this session's results when the endpoint or credentials rotate."""
    return sha256("\0".join(_config()).encode()).digest()


def _read(session: requests.Session, payload: dict) -> dict:
    endpoint, key = _config()
    parsed = urlsplit(endpoint)
    if (not key or parsed.scheme not in ("http", "https") or not parsed.hostname
            or parsed.username is not None or parsed.query or parsed.fragment):
        raise QueryError(_UNAVAILABLE)
    response = session.post(
        f"{endpoint}/api/v1/quality-traces/query", json=payload, headers={"X-API-Key": key},
        timeout=(5, 110), allow_redirects=False,
    )
    if response.status_code != 200:
        raise QueryError(_STATUS.get(response.status_code, _UNAVAILABLE))
    return response.json()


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
        identity = (meta["query_id"], meta["version"], meta["complete"], meta["failed_sources"],
                    summary, page["coverage"])
        if first is None:
            first = identity
        if (identity != first or meta["product"] != payload["product"]
                or set(meta["sections"]) != set(payload["sections"])
                or len(page["matches"]) != meta["returned_count"]
                or bool(cursor) != meta["has_more"] or cursor in seen
                or summary["input_count"] != len(submitted)):
            raise QueryError(_INVALID)
        for item in page["matches"]:
            inputs = {(i["type"], i["id"]) for i in item["matched_inputs"]}
            if (item["product"] != payload["product"] or item["section"] not in payload["sections"]
                    or item["event_id"] in events or not inputs or not inputs <= submitted
                    or item["source"] not in ("official", "replay", "clue")):
                raise QueryError(_INVALID)
            events.add(item["event_id"])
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
        "summary": summary, "coverage": page["coverage"], "matches": matches,
    }


def query(product: str, ids: dict[str, list[str]], sections: list[str]) -> dict:
    """Return an all-pages response, including explicit source coverage gaps."""
    try:
        with requests.Session() as session:
            session.trust_env = False
            return _collect(session, {"product": product, "sections": sections, **ids, "limit": 200})
    except requests.RequestException as exc:
        raise QueryError(_UNAVAILABLE) from exc
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        raise QueryError(_INVALID) from exc
