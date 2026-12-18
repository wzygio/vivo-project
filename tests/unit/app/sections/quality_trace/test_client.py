from copy import deepcopy

import pytest
import requests

from app.sections.quality_trace_domain.history import client


@pytest.fixture
def config(monkeypatch):
    monkeypatch.setenv("VIVO_TRACE_API_KEY", "fixture")
    monkeypatch.setenv("VIVO_TRACE_API_URL", "http://127.0.0.1:9999/")


def _page(event, more=False):
    return {
        "summary": {"event_count": 2, "input_count": 1, "matched_count": 1, "by_section": {}, "by_factor": {}},
        "meta": {
            "product": "Z517", "products": ["Z517"], "modules": ["SPC"],
            "query_id": "query", "sections": ["id_history"], "version": "V1",
            "returned_count": 1, "complete": True, "failed_sources": [],
            "has_more": more, "next_cursor": "page2" if more else None,
        },
        "matches": [{"product": "Z517", "section": "id_history", "factor": "SPC-OOS", "event_id": event,
                     "matched_inputs": [{"type": "sheet", "id": "001"}], "source": "official"}],
        "coverage": [{"product": "Z517", "section": "id_history", "factor": "SPC-OOS", "status": "hit"}],
    }


def _call(monkeypatch, pages, *, product="Z517", sections=("id_history",), modules=()):
    calls = []

    class Response:
        status_code = 200

        def json(self):
            return pages.pop(0)

    def post(self, url, **kw):
        assert url == "http://127.0.0.1:9999/api/v1/quality-traces/query"
        assert not self.trust_env and not kw["allow_redirects"]
        assert kw["headers"]["X-API-Key"] == "fixture"
        calls.append(deepcopy(kw["json"]))
        return Response()

    monkeypatch.setattr(requests.Session, "post", post)
    return calls, client.query(product, {"lot_ids": [], "sheet_ids": ["001"]}, list(sections), list(modules))


def test_full_request_uses_only_explicit_ids_and_all_pages(config, monkeypatch):
    calls, result = _call(monkeypatch, [_page("A", True), _page("B")])
    assert "cursor" not in calls[0] and calls[1]["cursor"] == "page2"
    assert [r["event_id"] for r in result["matches"]] == ["A", "B"]
    assert result["meta"]["next_cursor"] is None
    assert result["meta"]["returned_count"] == 2
    assert "fixture" not in str(result)


def test_lot_request_keeps_mapping_on_all_pages(monkeypatch):
    ids = {"lot_ids": ["L3Z66A006"], "sheet_ids": []}
    pages = [_page("A", True), _page("B")]
    for page in pages:
        page["lot_sheets"] = {"Z517": {"L3Z66A006": ["L3Z66A00601"]}}
        page["matches"][0].update(matched_inputs=[{"type": "lot", "id": "L3Z66A006"}],
                                  matched_sheet_ids=["L3Z66A00601"])

    def read(session, payload):
        assert payload["expand_lots"] and not payload["sheet_ids"]
        return pages[int("cursor" in payload)]

    monkeypatch.setattr(client, "_read", read)
    result = client.query("Z517", ids, ["id_history"])
    assert result["lot_sheets"] == pages[0]["lot_sheets"]
    pages[1]["lot_sheets"]["Z517"] = {}
    with pytest.raises(client.QueryError):
        client.query("Z517", ids, ["id_history"])
    with pytest.raises(client.QueryError):
        client.query("Z517", dict(ids, sheet_ids=["00000000001"]), [])


@pytest.mark.parametrize("change", ["version", "query_id", "product", "missing", "duplicate", "cursor", "wrong_id"])
def test_inconsistent_pages_never_exposed(config, monkeypatch, change):
    pages = [_page("A", True), _page("B")]
    if change == "missing":
        pages[0] = _page("A")
    elif change == "duplicate":
        pages[1] = _page("A")
    elif change == "cursor":
        pages[1] = _page("B", True)
    elif change == "wrong_id":
        pages[1]["matches"][0]["matched_inputs"][0]["id"] = "002"
    else:
        pages[1]["meta"][change] = "different"
    with pytest.raises(client.QueryError):
        _call(monkeypatch, pages)


@pytest.mark.parametrize("value", ["", "ftp://bad", "http://a:b@test/", "https://test/?a=1"])
def test_unsafe_config_never_connects(config, monkeypatch, value):
    monkeypatch.setenv("VIVO_TRACE_API_URL", value)
    with pytest.raises(client.QueryError):
        _call(monkeypatch, [])


def test_optional_scope_is_omitted_and_actual_scope_is_preserved(config, monkeypatch):
    pages = [_page("A", True), _page("A")]
    for page in pages:
        page["meta"].update(product=None, products=["Z517", "M678"])
    pages[-1]["matches"][0]["product"] = "M678"
    calls, result = _call(monkeypatch, pages, product=None, sections=())
    assert all(not {"product", "sections", "modules"}.intersection(call) for call in calls)
    assert [m["product"] for m in result["matches"]] == ["Z517", "M678"]


def test_explicit_modules_are_sent_on_every_page(config, monkeypatch):
    calls, _ = _call(monkeypatch, [_page("A", True), _page("B")], modules=["SPC"])
    assert all(call["modules"] == ["SPC"] for call in calls)
    with pytest.raises(client.QueryError):
        _call(monkeypatch, [_page("A", True), _page("B")], modules=["AOI_RS"])


@pytest.mark.parametrize("key", ["modules", "products", "sections", "coverage", "matches"])
def test_auto_scope_never_accepts_swapped_pages_or_foreign_items(config, monkeypatch, key):
    pages = [_page("A", True), _page("B")]
    for page in pages:
        page["meta"]["product"] = None
    if key in {"matches", "coverage"}:
        for page in pages:
            page[key][0]["product"] = "M678"
    else:
        pages[-1]["meta"][key].append({"modules": "AOI_RS", "products": "M678", "sections": "trend_history"}[key])
    with pytest.raises(client.QueryError):
        _call(monkeypatch, pages, product=None, sections=())


@pytest.mark.parametrize("field,value", [("products", "Z517"), ("modules", []), ("sections", [None])])
def test_invalid_scope_is_rejected_even_when_filters_are_omitted(config, monkeypatch, field, value):
    pages = [_page("A", True), _page("B")]
    for page in pages:
        page["meta"]["product"] = None
        page["meta"][field] = value
    with pytest.raises(client.QueryError):
        _call(monkeypatch, pages, product=None, sections=())


@pytest.fixture
def local_host(monkeypatch, tmp_path):
    from hashlib import sha256
    import json
    from api.anomaly import anomaly_api_service as host

    monkeypatch.delenv("VIVO_TRACE_API_URL", raising=False)
    monkeypatch.delenv("VIVO_TRACE_API_KEY", raising=False)
    monkeypatch.setenv("API_KEY", "fixture")
    profile = tmp_path / "deployment.json"
    state = tmp_path / "service.json"
    deployment = dict(
        version=1,
        project_root=str(host.ROOT),
        host="0.0.0.0",
        port=9999,
        clients=[
            dict(
                client_id="local",
                key_sha256=sha256(b"fixture").hexdigest(),
                products=["Z517"],
                factories=["ARRAY"],
                sub_domains=["SPC"],
            )
        ],
    )
    profile.write_text(json.dumps(deployment), encoding="utf-8")
    state.write_text(
        json.dumps(
            dict(
                status="running", port=9999, project_root=str(host.ROOT), host="0.0.0.0", owned=[{"pid": 42}]
            )
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(host, "PROFILE", profile)
    monkeypatch.setattr(host, "STATE", state)
    monkeypatch.setattr(
        host, "listener_owned", lambda records, port: records == [{"pid": 42}] and port == 9999
    )
    return host


def test_same_host_uses_existing_authorized_project_key(local_host, monkeypatch):
    calls, _ = _call(monkeypatch, [_page("A", True), _page("B")])
    assert len(calls) == 2
    old = client.access_revision()
    monkeypatch.setenv("API_KEY", "unrecognized")
    assert old != client.access_revision()


@pytest.mark.parametrize("broken", ["key", "profile", "state", "listener", "endpoint_only", "key_only"])
def test_local_key_never_sent_to_unverified_endpoint(local_host, monkeypatch, broken):
    if broken == "key":
        monkeypatch.setenv("API_KEY", "other")
    elif broken == "profile":
        local_host.PROFILE.write_text("{}", encoding="utf-8")
    elif broken == "state":
        local_host.STATE.write_bytes(bytes(16))
    elif broken == "listener":
        monkeypatch.setattr(local_host, "listener_owned", lambda *_: False)
    elif broken == "endpoint_only":
        monkeypatch.setenv("VIVO_TRACE_API_URL", "https://remote.invalid")
    else:
        monkeypatch.setenv("VIVO_TRACE_API_KEY", "fixture")
    with pytest.raises(client.QueryError):
        _call(monkeypatch, [])
