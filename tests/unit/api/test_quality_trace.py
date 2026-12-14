"""Both report and portable clients may query IDs with Yield unavailable."""

from datetime import date
from hashlib import sha256

import pytest
from fastapi.testclient import TestClient

from api.anomaly.main import create_app
from api.anomaly.settings import ApiClient

URL = "/api/v1/quality-traces/query"
HEAD = {"X-API-Key": "quality-fixture"}
BODY = {"product": "Z517", "lot_ids": ["001", "001"], "sections": ["id_history"], "limit": 1}


@pytest.fixture
def client():
    state = {"status": "hit"}

    def fetch(product, ids, sections, factories, domains, today):
        assert product == "Z517" and ids["lot"] == ("001",) and isinstance(today, date)
        assert domains == ("AOI_TT",)
        rows = [
            {
                "product": product,
                "section": "id_history",
                "factor": "AOI_TT-OOS",
                "event_id": str(i),
                "matched_inputs": [{"type": "lot", "id": "001"}],
                "source": "official",
                "factory": "ARRAY",
                "parameter": "A",
                "step_id": "01",
            }
            for i in range(2)
        ]
        status = state["status"]
        return {
            "matches": rows if status == "hit" else [],
            "coverage": [
                {
                    "section": "id_history",
                    "factor": "AOI_TT-OOS",
                    "status": status,
                    "windows": [],
                    "reason": "",
                }
            ],
        }

    principal = ApiClient(
        "quality", sha256(b"quality-fixture").hexdigest(), ("Z517",), ("ARRAY",), ("AOI_TT",)
    )
    app = create_app(
        service=object(),
        quality_service=fetch,
        trace_service=object(),
        clients_provider=lambda: (principal,),
        enabled_products=lambda: ["Z517"],
    )
    with TestClient(app) as session:
        yield session, state


def test_independent_cursor_and_scope(client):
    c, state = client
    assert c.get("/api/v1/yield-traces", headers=HEAD).status_code == 403
    assert c.post(URL, json=BODY).status_code == 401
    assert c.post(URL, json=dict(BODY, product="Z333"), headers=HEAD).status_code == 403
    page = c.post(URL, json=BODY, headers=HEAD).json()
    assert page["summary"]["event_count"] == 2 and page["summary"]["input_count"] == 1
    assert page["summary"]["matched_count"] == 1
    assert page["meta"]["has_more"] and page["meta"]["complete"]
    query = dict(BODY, cursor=page["meta"]["next_cursor"])
    end = c.post(URL, json=query, headers=HEAD).json()
    assert end["meta"]["query_id"] == page["meta"]["query_id"]
    assert not end["meta"]["has_more"] and end["matches"] != page["matches"]
    state["status"] = "no_match"
    assert c.post(URL, json=query, headers=HEAD).status_code == 410
    state["status"] = "unavailable"
    assert c.post(URL, json=BODY, headers=HEAD).status_code == 503


@pytest.mark.parametrize(
    "extra",
    [
        {"mode": "yield"},
        {"lot_ids": []},
        {"lot_ids": [1]},
        {"sections": []},
        {"sections": ["other"]},
        {"lot_ids": ["a b"]},
        {"lot_ids": [""]},
        {"lot_ids": [str(i) for i in range(1001)]},
        {"factory": "ARRAY", "defect_group": "X"},
    ],
)
def test_invalid_inputs(client, extra):
    c, _ = client
    assert c.post(URL, json=dict(BODY, **extra), headers=HEAD).status_code == 422


def test_auth_by_section_and_input_size():
    principal = ApiClient("qt", sha256(b"quality-fixture").hexdigest(), ("Z517",), ("OLED",), ("Q-Time",))
    app = create_app(
        service=object(),
        quality_service=lambda *a: pytest.fail("unauthorized read"),
        clients_provider=lambda: (principal,),
        enabled_products=lambda: ["Z517"],
    )
    with TestClient(app, headers=HEAD) as c:
        for choice in [["trend_history"], ["id_history", "trend_history"]]:
            assert c.post(URL, json=dict(BODY, sections=choice)).status_code == 403
        assert c.post(URL, json=dict(BODY, factors=["SPC-OOS"])).status_code == 403
        assert c.post(URL, json=dict(BODY, history_factory="TP")).status_code == 403
        assert (
            c.post(URL, json=dict(BODY, history_start="2026-12-10", history_end="2026-12-01")).status_code
            == 422
        )
        assert c.post(URL, content=b" " * (2 * 1024 * 1024 + 1)).status_code == 413


def test_only_lot_requires_sheet_without_yield():
    principal = ApiClient("spc", sha256(b"quality-fixture").hexdigest(), ("Z517",), ("OLED",), ("SPC",))
    app = create_app(
        service=object(), clients_provider=lambda: (principal,), enabled_products=lambda: ["Z517"]
    )
    with TestClient(app, headers=HEAD) as c:
        response = c.post(URL, json=dict(BODY, sections=["trend_history"], factors=["SPC-CPM"]))
        assert response.status_code == 200
        data = response.json()
        assert [r["reason"] for r in data["coverage"]] == ["sheet_required"]
        assert not data["matches"]
