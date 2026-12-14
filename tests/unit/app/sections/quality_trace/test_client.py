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
            "product": "Z517", "query_id": "query", "sections": ["id_history"], "version": "V1",
            "returned_count": 1, "complete": True, "failed_sources": [],
            "has_more": more, "next_cursor": "page2" if more else None,
        },
        "matches": [{"product": "Z517", "section": "id_history", "factor": "SPC-OOS", "event_id": event,
                     "matched_inputs": [{"type": "sheet", "id": "001"}], "source": "official"}],
        "coverage": [{"section": "id_history", "factor": "SPC-OOS", "status": "hit"}],
    }


def _call(monkeypatch, pages):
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
    return calls, client.query("Z517", {"lot_ids": [], "sheet_ids": ["001"]}, ["id_history"])


def test_full_request_uses_only_explicit_ids_and_all_pages(config, monkeypatch):
    calls, result = _call(monkeypatch, [_page("A", True), _page("B")])
    assert "cursor" not in calls[0] and calls[1]["cursor"] == "page2"
    assert [r["event_id"] for r in result["matches"]] == ["A", "B"]
    assert result["meta"]["next_cursor"] is None
    assert result["meta"]["returned_count"] == 2
    assert "fixture" not in str(result)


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
