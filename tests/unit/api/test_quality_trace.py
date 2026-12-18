"""Both report and portable clients may query IDs with Yield unavailable."""

from datetime import date
from hashlib import sha256

import pytest
from fastapi.testclient import TestClient

from api.anomaly.main import create_app
from api.anomaly.settings import ApiClient

URL = "/api/v1/quality-traces/query"
MODULES = ["SPC", "AOI_TT", "AOI_RS", "Q-Time", "IQC_LIFETIME", "IQC_MATERIAL"]
HEAD = {"X-API-Key": "quality-fixture"}
BODY = {"product": "Z517", "lot_ids": ["001", "001"], "sections": ["id_history"], "limit": 1}


@pytest.fixture
def client():
    state = {"status": "hit"}

    def fetch(product, ids, sections, factories, domains, today):
        assert product == "Z517" and ids["lot"] == ("001",) and isinstance(today, date)
        assert domains == tuple(MODULES[:4])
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
    assert c.post(URL, json=dict(BODY, product="Z333"), headers=HEAD).status_code == 422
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


def test_valid_key_is_the_only_access_check():
    principal = ApiClient("qt", sha256(b"quality-fixture").hexdigest(), ("OTHER",), ("TP",), ("Q-Time",))
    calls = []

    def fetch(product, ids, sections, factories, domains, today, **options):
        calls.append((product, sections, factories, domains))
        return {
            "matches": [],
            "coverage": [{"section": "trend_history", "factor": "IQC-LIFETIME", "status": "no_match"}],
        }

    app = create_app(
        service=object(),
        quality_service=fetch,
        clients_provider=lambda: (principal,),
        enabled_products=lambda: ["Z517"],
    )
    with TestClient(app, headers=HEAD) as c:
        body = {
            "sheet_ids": ["L3Z66900T19"],
            "product": "Z517",
            "history_factory": "OLED",
            "modules": ["IQC_LIFETIME", "IQC_MATERIAL"],
        }
        assert c.post(URL, json=body, headers={"X-API-Key": "invalid"}).status_code == 401
        assert not calls
        assert c.post(URL, json=body).status_code == 200
        assert calls == [("Z517", ("trend_history",), ("OLED",), ("IQC_LIFETIME", "IQC_MATERIAL"))]
        assert (
            c.post(URL, json=dict(BODY, history_start="2026-12-10", history_end="2026-12-01")).status_code
            == 422
        )
        assert c.post(URL, content=b" " * (2 * 1024 * 1024 + 1)).status_code == 413


def test_lot_expansion_is_opt_in_and_product_scoped(monkeypatch):
    from src.quality_trace_domain import composition
    from src.quality_trace_domain.infrastructure.history import publications
    from src.inline_domain import composition as inline

    lot = "L3Z66A006"
    sheets = [lot + "01", lot + "02"]
    opened = []

    def lookup(product, lots):
        assert lots == (lot,)
        return {lot: sheets} if product == "Z517" else {}

    def trend(product, domain, ids, *args):
        opened.append((product, ids))
        return {"status": "hit", "matches": [{
            "matched_inputs": [{"type": "sheet", "id": sheet} for sheet in ids],
            "factory": "ARRAY", "period": "2026-12-01",
        }]}

    def direct(product, domain, kind, ids, *args):
        assert ids["lot"] == {lot}
        assert ids["sheet"] == (set(sheets) if product == "Z517" else set())
        return {"status": "hit", "matches": [{
            "matched_ids": [lot], "entity_type": "lot", "entity_id": lot, "factory": "ARRAY",
        }]}

    monkeypatch.setattr(composition, "hidden_row", lambda *args: False)
    monkeypatch.setattr(inline, "query_aoi", trend)
    monkeypatch.setattr(publications, "_factor", direct)
    principal = ApiClient("fixture", sha256(b"quality-fixture").hexdigest(), ("Z517",), ("ARRAY",), ("SPC",))
    app = create_app(
        service=object(), clients_provider=lambda: (principal,), enabled_products=lambda: ["Z517", "M678"],
        quality_service=composition.build_history(lookup_sheets=lookup),
    )
    body = dict(lot_ids=[lot, lot], expand_lots=True, factors=["AOI_RS-TREND", "Q-Time-ARRAY"])
    with TestClient(app, headers=HEAD) as c:
        assert c.post(URL, json=dict(body, sheet_ids=sheets)).status_code == 422
        assert c.post(URL, json=dict(body, sheet_ids=sheets, lot_ids=[])).status_code == 422
        data = c.post(URL, json=body).json()
    assert opened == [("Z517", tuple(sheets))]
    assert data["lot_sheets"] == {"Z517": {lot: sheets}, "M678": {}}
    assert data["summary"]["input_count"] == data["summary"]["matched_count"] == 1
    assert len(data["matches"]) == 3
    assert [r["matched_sheet_ids"] for r in data["matches"]] == [[], sheets, []]
    assert all(r["matched_inputs"] == [{"type": "lot", "id": lot}] for r in data["matches"])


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


@pytest.fixture
def scoped():
    calls = []
    bad = set()

    def fetch(product, ids, sections, factories, domains, today, **options):
        calls.append((product, sections, domains, options))
        if product in bad:
            raise OSError
        section = sections[0]
        factor = {
            "SPC": "SPC-CPK" if section == "trend_history" else "SPC-OOS",
            "Q-Time": "Q-Time-OLED",
            "IQC_MATERIAL": "IQC-MATERIAL",
        }[domains[0]]
        return {
            "matches": [
                {
                    "product": product,
                    "section": section,
                    "factor": factor,
                    "event_id": product + "-event",
                    "matched_inputs": [{"type": "sheet", "id": "001"}],
                    "source": "official",
                    "factory": "OLED",
                }
            ],
            "coverage": [{"section": section, "factor": factor, "status": "hit"}],
        }

    principal = ApiClient(
        "quality",
        sha256(b"quality-fixture").hexdigest(),
        ("A", "B", "disabled"),
        ("OLED",),
        ("SPC", "Q-Time", "IQC_MATERIAL", "Yield"),
    )
    app = create_app(
        service=object(),
        quality_service=fetch,
        clients_provider=lambda: (principal,),
        enabled_products=lambda: ["B", "C", "A", "B"],
    )
    with TestClient(app, headers=HEAD) as session:
        yield session, calls, bad


def test_default_scope_and_cross_product_page(scoped):
    c, calls, _ = scoped
    body = {"sheet_ids": ["001"], "limit": 1}
    data = c.post(URL, json=body).json()
    meta = data["meta"]
    assert meta["product"] is None and meta["products"] == ["B", "C", "A"]
    assert meta["modules"] == MODULES
    assert meta["sections"] == ["id_history", "trend_history"]
    assert [v[0] for v in calls] == ["B", "C", "A"]
    assert [row["product"] for row in data["coverage"]] == ["B", "C", "A"]
    assert data["summary"]["event_count"] == 3
    assert data["summary"]["matched_count"] == data["summary"]["input_count"] == 1
    page = dict(body, cursor=meta["next_cursor"])
    assert c.post(URL, json=page).json()["matches"][0]["product"] == "C"
    assert c.post(URL, json=dict(page, modules=["SPC"])).status_code == 410


@pytest.mark.parametrize("module,section", [("Q-Time", "id_history"), ("IQC_MATERIAL", "trend_history")])
def test_module_only_infers_section(scoped, module, section):
    c, calls, _ = scoped
    data = c.post(URL, json={"sheet_ids": ["001"], "product": "A", "modules": [module, module]}).json()
    assert data["meta"]["sections"] == [section]
    assert data["meta"]["modules"] == [module]
    assert calls == [("A", (section,), (module,), {})]


def test_filter_options_and_partial_product(scoped):
    c, calls, bad = scoped
    bad.add("A")
    body = {"sheet_ids": ["001"], "modules": [], "factors": ["SPC-CPK"], "history_start": "2026-12-01"}
    data = c.post(URL, json=body).json()
    assert calls[0] == (
        "B",
        ("trend_history",),
        ("SPC",),
        {"factors": ("SPC-CPK",), "history_start": date(2026, 12, 1)},
    )
    assert data["meta"]["complete"] is False
    assert data["coverage"][-1]["status"] == "unavailable" and data["coverage"][-1]["product"] == "A"
    assert data["matches"][0]["product"] == "B"
    bad.update(["B", "C"])
    assert c.post(URL, json=body).status_code == 503


@pytest.mark.parametrize(
    "extra,code",
    [
        ({"modules": ["Yield"]}, 422),
        ({"modules": ["IQC_LIFETIME"], "history_factory": "TP"}, 422),
        ({"modules": ["Q-Time"], "sections": ["trend_history"]}, 422),
        ({"modules": ["SPC"], "factors": ["Q-Time-OLED"]}, 422),
        ({"factors": ["UNKNOWN"]}, 422),
        ({"product": "disabled"}, 422),
    ],
)
def test_bad_scope_rejected_before_read(scoped, extra, code):
    c, calls, _ = scoped
    assert c.post(URL, json=dict(sheet_ids=["001"], **extra)).status_code == code
    assert not calls


def test_unselected_modules_do_not_open_sources(monkeypatch):
    from src.inline_domain import composition as inline
    from src.quality_trace_domain import composition
    from src.quality_trace_domain.infrastructure.history import publications

    opened = []

    def read_id(product, domain, kind, *args):
        opened.append((product, domain, kind))
        return {"status": "no_match", "matches": []}

    def read_aoi(product, domain, *args):
        opened.append((product, domain, "trend"))
        return {"status": "no_match", "matches": []}

    monkeypatch.setattr(publications, "_factor", read_id)
    monkeypatch.setattr(composition, "hidden_row", lambda *args: False)
    monkeypatch.setattr(inline, "query_aoi", read_aoi)
    monkeypatch.setattr(
        inline, "build_capability_alert_query", lambda *a, **kw: pytest.fail("unexpected SPC")
    )
    principal = ApiClient(
        "fixture",
        sha256(b"quality-fixture").hexdigest(),
        ("Z517",),
        ("OLED",),
        ("SPC", "AOI_TT", "AOI_RS", "Q-Time"),
    )
    app = create_app(
        service=object(), clients_provider=lambda: (principal,), enabled_products=lambda: ["Z517"]
    )
    with TestClient(app, headers=HEAD) as c:
        response = c.post(
            URL,
            json={"lot_ids": ["L3Z66900T"], "sheet_ids": ["L3Z66900T19"], "modules": ["AOI_RS", "Q-Time"]},
        )
        assert response.status_code == 200
        assert opened == [
            ("Z517", "AOI_RS", "OOC"),
            ("Z517", "AOI_RS", "OOS"),
            ("Z517", "Q-Time", "ARRAY"),
            ("Z517", "Q-Time", "OLED"),
            ("Z517", "AOI_RS", "trend"),
        ]
        assert response.json()["meta"]["modules"] == ["AOI_RS", "Q-Time"]


def test_full_selection_matches_default_with_lot_only(monkeypatch):
    from src.quality_trace_domain.infrastructure.history import publications

    monkeypatch.setattr(publications, "_factor", lambda *args: {"status": "no_match", "matches": []})
    principal = ApiClient("fixture", sha256(b"quality-fixture").hexdigest(), ("Z517",), ("ARRAY",), ("SPC",))
    app = create_app(
        service=object(), clients_provider=lambda: (principal,), enabled_products=lambda: ["Z517"]
    )
    with TestClient(app, headers=HEAD) as c:
        body = {"lot_ids": ["L3Z66A006"]}
        default = c.post(URL, json=body).json()
        explicit = c.post(URL, json=dict(body, modules=MODULES))
        assert explicit.status_code == 200
        data = explicit.json()
        assert data["meta"]["modules"] == default["meta"]["modules"] == MODULES
        assert data["coverage"] == default["coverage"]
        assert len(data["coverage"]) == 14
        assert {r["factor"] for r in data["coverage"] if r["reason"] == "sheet_required"} == {
            "SPC-CPK",
            "SPC-CPM",
            "AOI_RS-TREND",
            "AOI_TT-TREND",
            "IQC-LIFETIME",
            "IQC-MATERIAL",
        }
