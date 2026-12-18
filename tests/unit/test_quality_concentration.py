"""Batch-level tests exercise the actual projection, indexed reads and calculations."""
from datetime import date, datetime
from hashlib import sha256
from types import SimpleNamespace

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from api.anomaly.main import create_app
from api.anomaly.settings import ApiClient
from src.quality_trace_domain.composition import build_concentration
from src.quality_trace_domain.infrastructure.concentration.store import ConcentrationStore
from src.quality_trace_domain.infrastructure.concentration.publish import publish_inline, publish_qtime

DAY = date(2026, 12, 14)
START = date(2026, 11, 1)
SHEETS = [f"Z0000000{i:01d}01" for i in range(9)]
PATH = "/api/v1/quality-traces/concentration"


@pytest.fixture
def store(tmp_path):
    return ConcentrationStore(tmp_path)


def run(store, module="SPC", factory="ARRAY", **kwargs):
    service = build_concentration(store, visible=lambda *_: True)
    return service(("Z517",), (module,), (factory,), tuple(SHEETS), DAY, **kwargs)


def point(i, value, day="2026-12-01", chamber="A", **fields):
    return dict(prod_code="Z517", factory="ARRAY", step_id="S1", param_name="width",
                sheet_id=SHEETS[i], sheet_start_time=pd.Timestamp(day), param_value=value,
                lsl=1., usl=11., main_eqp_type="CHAMBER", main_process_unit_id=chamber,
                **fields)


def spc(store):
    points = [point(i, v) for i in range(6) for v in (2., 10.)]
    points += [point(i, v, chamber="B") for i in range(6, 9) for v in (5., 7.)]
    points += [point(i, v, "2026-12-08", "C") for i in range(3) for v in (5., 7.)]
    points += [dict(point(1, 999), sheet_id="OTHER000001")]
    report = SimpleNamespace(raw_measurements_df=pd.DataFrame(points))
    publish_inline(store, "spc", "Z517", START, DAY, report)
    assert report.raw_measurements_df.iloc[-1].param_value == 999


def test_only_selected_points_weekly_and_chamber_comparisons(store):
    spc(store)
    result = run(store)
    series = {s["dimension"]: s for s in result["series"] if s["period"] != "2026-W50"}
    week, other = series["week"]["groups"]
    assert (week["label"], week["count"], other["count"]) == ("2026-W49", 9, 3)
    assert week["cpk"] == pytest.approx(5 / (3 * pd.Series([2.,10.]*6+[5.,7.]*3).std()))
    assert week["decision"] == "concentrated"
    a, b = series["chamber"]["groups"]
    assert a["count"] == 6 and b["count"] == 3 and a["decision"] == "concentrated"
    assert a["share"] == pytest.approx(2/3)
    assert result["coverage"][0]["matched_sheets"] == 9
    assert result["complete"]


def test_lot_api_expands_once_and_matches_direct_sheet_analysis(store):
    spc(store)
    calls = []
    lots = [s[:9] for s in SHEETS]

    def lookup(product, requested):
        calls.append((product, requested))
        return {s[:9]: [s, s] for s in SHEETS if s[:9] in requested}

    service = build_concentration(store, visible=lambda *_: True, lookup_sheets=lookup)
    principal = ApiClient("demo", sha256(b"demo").hexdigest(), ("Z517",), ("ARRAY",))
    app = create_app(concentration_service=service, clients_provider=lambda: [principal],
                     enabled_products=lambda: ["Z517"], clock=lambda: datetime(2026, 12, 14, 12))
    with TestClient(app, headers={"X-API-Key": "demo"}) as client:
        for body in ({}, {"lot_ids": ["bad"]}, {"lot_ids": lots, "sheet_ids": SHEETS},
                     {"lot_ids": SHEETS}, {"lot_ids": lots * 112}):
            assert client.post(PATH, json=body).status_code == 422
        direct = client.post(PATH, json={"module": "SPC", "sheet_ids": SHEETS}).json()
        assert not calls
        response = client.post(PATH, json={"module": "SPC", "lot_ids": lots + lots})
        assert response.status_code == 200 and calls == [("Z517", tuple(lots))]
        assert not any(lot in response.text for lot in lots)
        data = response.json()
        assert data["lot_summary"] == {"resolved_lots": 9, "sheets_by_product": {"Z517": 9}}
        assert data["input_count"] == 9
        assert data["series"] == direct["series"] and data["coverage"] == direct["coverage"]


def test_lot_no_mapping_partial_failure_and_hidden_scope_skip_partitions(store):
    spc(store)
    opened = []

    def lookup(product, lots):
        opened.append(product)
        if product == "Missing":
            raise OSError
        return {lots[0]: SHEETS[:1]} if product == "Z517" else {}

    service = build_concentration(store, visible=lambda p, m: p != "Hidden", lookup_sheets=lookup)
    data = service(("Z517", "Missing", "Empty", "Hidden"), ("SPC",), ("ARRAY",), (), DAY,
                   lots=(SHEETS[0][:9], "Z99999999"))
    assert opened == ["Z517", "Missing", "Empty"]
    assert data["lot_summary"] == {"resolved_lots": 1, "sheets_by_product": {
        "Z517": 1, "Missing": None, "Empty": 0, "Hidden": 0}}
    assert not data["complete"]
    assert [item["status"] for item in data["coverage"]] == ["ok", "unavailable", "no_match", "no_match"]
    assert {row["product"] for row in data["series"]} == {"Z517"}


def test_single_group_zero_sigma_and_unknown_chamber_are_not_positive(store):
    points = pd.DataFrame([point(i, 6., chamber="UNKNOWN") for i in range(4)])
    publish_inline(store, "spc", "Z517", START, DAY, SimpleNamespace(raw_measurements_df=points))
    data = run(store)
    assert [s["dimension"] for s in data["series"]] == ["week"]
    group = data["series"][0]["groups"][0]
    assert group["cpk"] is None and group["decision"] == "insufficient"
    assert data["coverage"][0]["chamber_count"] == 0


def detail(i, day="2026-12-01", **fields):
    return dict(prod_code="Z517", factory="OLED", step_id="S1",
                sheet_id=SHEETS[i]+"1", start_time=pd.Timestamp(day), **fields)


def test_tt_only_total_distinct_glass_and_no_unselected_ids(store):
    rows = [detail(i, tt_name="Total1", tt_qty=10, particle_size="Total") for i in range(6)]
    rows += [detail(i, "2026-12-02", tt_name="Total1", tt_qty=2, particle_size="Total")
             for i in range(6, 9)]
    rows += [dict(rows[0], particle_size="L"), dict(rows[0], sheet_id=SHEETS[0]+"2"),
             dict(rows[0], sheet_id=SHEETS[0]+"3", tt_qty=200)]
    publish_inline(store, "aoi_tt", "Z517", START, DAY, SimpleNamespace(tt_details_df=pd.DataFrame(rows)))
    data = run(store, "AOI_TT", "OLED")
    first, last = data["series"][0]["groups"]
    assert (first["count"], first["value"], last["value"]) == (7, 10, 2)
    assert first["decision"] == "concentrated" and first["baseline"] == 2
    assert data["coverage"][0]["matched_sheets"] == 9


def test_rs_counts_passage_without_defects_and_rejects_missing_denominator(store):
    passes = [detail(i) for i in range(6)] + [detail(i, "2026-12-02") for i in range(6, 9)]
    rows = [detail(0, rs_code="R", code_qty=12), detail(1, "2026-12-03", rs_code="R", code_qty=7)]
    report = SimpleNamespace(rs_details_df=pd.DataFrame(rows), pass_through_df=pd.DataFrame(passes+passes))
    publish_inline(store, "aoi_rs", "Z517", START, DAY, report)
    data = run(store, "AOI_RS", "OLED")
    first, last, missing = data["series"][0]["groups"]
    assert first["count"] == 6 and first["value"] == 2
    assert last["value"] == 0 and first["decision"] == "concentrated"
    assert missing["count"] == 0 and missing["value"] is None
    assert missing["decision"] == "insufficient" and not data["complete"]


def test_qtime_related_lots_do_not_multiply_by_selected_sheets(store):
    rows = [dict(prodcode="Z517", shop="ARRAY", f_step="X", t_step="Y", lot_id=s[:9]+"AA",
                 timekey="2026120"+("1" if i < 6 else "2")+"120000",
                 wait_time=9 if i < 6 else 3, q_spec=10) for i, s in enumerate(SHEETS)]
    publish_qtime(store, ("Z517",), "ARRAY", DAY, pd.DataFrame(rows))
    data = build_concentration(store, visible=lambda *_: True)(
        ("Z517",), ("Q-Time",), ("ARRAY",), (*SHEETS, SHEETS[0][:9]+"02"), DAY)
    series = data["series"][0]
    assert series["unit"] == "Lot" and series["parameter"] == "Y"
    first = series["groups"][0]
    assert (first["count"], first["value"], first["decision"]) == (6, 90, "concentrated")


def test_api_auth_scope_public_response_and_failure(store):
    spc(store)
    principal = ApiClient("demo", sha256(b"demo").hexdigest(), ("Z517",), ("ARRAY",))
    service = build_concentration(store, visible=lambda *_: True)
    app = create_app(concentration_service=service, clients_provider=lambda: [principal],
                     enabled_products=lambda: ["Z517"], clock=lambda: datetime(2026, 12, 14, 12))
    payload = dict(sheet_ids=SHEETS+SHEETS[:1])
    with TestClient(app) as client:
        assert client.post(PATH, json=payload).status_code == 401
        client.headers["X-API-Key"] = "demo"
        for bad in ({"sheet_ids":[]}, {"sheet_ids":["bad"]}, {"product":"NO"}, {"flag":True}):
            assert client.post(PATH, json={**payload, **bad}).status_code == 422
        response = client.post(PATH, json=payload)
        assert response.status_code == 200 and not response.json()["complete"]
        assert len(response.json()["coverage"]) == 12
        assert not any(term in response.text for term in ("flag", "param_value", "sheet_id", "parquet"))
        response = client.post(PATH, json={**payload, "module":"SPC", "factory":"ARRAY"})
        assert response.json()["complete"] and response.json()["input_count"] == 9
        assert client.post(PATH, json={**payload, "product":"Z517", "module":"SPC",
                                       "factory":"ARRAY"}).status_code == 200
        assert client.post(PATH, json=payload, headers={"content-length": "2097153"}).status_code == 413
        assert client.post(PATH, json={**payload,"module":"AOI_TT"}).status_code == 503


def test_rs_zero_only_selected_population_preserves_station_catalog(store):
    specs = pd.DataFrame([dict(factory="OLED", step_id="S2", rs_code="X")])
    report = SimpleNamespace(
        rs_details_df=pd.DataFrame([dict(detail(0, rs_code="A", code_qty=99), sheet_id="Z99999999011")]),
        pass_through_df=pd.DataFrame([detail(0), dict(detail(1), step_id="S2")]),
        spec_df=specs,
    )
    publish_inline(store, "aoi_rs", "Z517", START, DAY, report)
    data = run(store, "AOI_RS", "OLED")
    assert [(s["step_id"], s["groups"][0]["value"]) for s in data["series"]] == [("S1", 0), ("S2", 0)]


def test_group_pruning_keeps_matching_bounds_for_long_lists(store):
    import pyarrow.parquet as pq
    from src.quality_trace_domain.infrastructure.concentration.store import matching_groups, ROW_GROUP_SIZE

    keys = [str(i).zfill(11) for i in range(ROW_GROUP_SIZE * 4)]
    facts = pd.DataFrame(dict(lookup=keys, carrier=keys, day=str(DAY), step="S1", parameter="A", value=1))
    store.publish("Z517", "AOI_TT", "ARRAY", START, DAY, facts)
    selected = keys[:998] + [keys[ROW_GROUP_SIZE - 1], keys[-1]]
    with pq.ParquetFile(next(store.root.rglob("*.parquet"))) as pf:
        assert matching_groups(pf, selected) == [0, 3]
    data, _, _ = store.read("Z517", "AOI_TT", "ARRAY", selected)
    assert list(data.lookup) == selected


def test_stale_partial_empty_and_broken_file_do_not_look_like_current_success(store):
    report = SimpleNamespace(raw_measurements_df=pd.DataFrame([point(0, 4)]))
    publish_inline(store, "spc", "Z517", START, date(2026, 12, 10), report)
    assert run(store)["coverage"][0]["status"] == "partial"
    publish_inline(store, "spc", "Z517", START, DAY, SimpleNamespace(raw_measurements_df=pd.DataFrame()))
    assert run(store)["coverage"][0]["status"] == "no_match"
    next(store.root.rglob("ARRAY.parquet")).write_bytes(b"bad")
    with pytest.raises(ValueError, match="No usable"):
        run(store)


def test_hidden_scopes_never_read(store, monkeypatch):
    monkeypatch.setattr(store, "read", lambda *a: pytest.fail("hidden scope was read"))
    data = build_concentration(store, visible=lambda *_: False)(
        ("Z517",), ("SPC",), ("ARRAY",), tuple(SHEETS), DAY)
    assert data["coverage"][0]["matched_sheets"] == 0 and data["series"] == []


def test_equal_volume_and_small_samples_do_not_trigger():
    from src.quality_trace_domain.core.concentration.analysis import judge

    a, b = judge("SPC", [dict(count=3, value=.2), dict(count=3, value=2.)])
    assert a["decision"] == b["decision"] == "not_concentrated"
    a, b = judge("AOI_TT", [dict(count=8, value=9.), dict(count=2, value=1.)])
    assert a["decision"] == b["decision"] == "insufficient"


def test_qtime_invalid_specs_are_not_silently_discarded(store):
    rows = [dict(prodcode="Z517", shop="OLED", f_step="X", t_step="Y", lot_id=SHEETS[0][:9]+suffix,
                 timekey="20261201120000", wait_time=9, q_spec=spec) for suffix, spec in [("AA", 10), ("AB", 0)]]
    publish_qtime(store, ("Z517",), "OLED", DAY, pd.DataFrame(rows))
    data = run(store, "Q-Time", "OLED")
    group = data["series"][0]["groups"][0]
    assert not data["complete"] and group["count"] == 2 and group["value"] is None


def test_qtime_inspection_forwards_only_fresh_results(monkeypatch, caplog):
    from src.indicator_domain.application.qtime import cached_monitoring as cached
    calls = []
    refreshes = tuple(SimpleNamespace(shop=shop, refreshed_from_database=True, row_count=i,
                      source_start=str(START), source_end=str(DAY), refreshed_at=str(DAY))
                      for i, shop in enumerate(cached.QTIME_SHOPS))
    fake = SimpleNamespace(decoration_path=None, publish_alert_results=lambda *_: None)
    def monitor(service, shop, **kwargs):
        return SimpleNamespace(details=pd.DataFrame({"shop":[shop]}), alert_publication_error="",
                               data_health={"status":"fresh" if shop=="OLED" else "stale"})
    monkeypatch.setattr(cached, "get_cached_shop_monitoring", monitor)
    assert cached.publish_refreshed_qtime_alerts(
        fake, refreshes, as_of=DAY, publish_details=lambda s, d, f: calls.append((s, d, len(f))))
    assert calls == [("ARRAY", DAY, 0), ("OLED", DAY, 1)]
    assert "QTIME_DETAIL_PUBLICATION_FAILED shop=TP" in caplog.text


def test_inline_session_publishes_and_isolates_index_failure(store, caplog):
    from api.inspection.producers_inline import InlineProductionSession
    session = InlineProductionSession(object(), "Z517", DAY, concentration=store)
    session._spc_source_proof = dict(start_date="2026-11-20", end_date=str(DAY))
    report = SimpleNamespace(raw_measurements_df=pd.DataFrame([point(0, 5)]))
    session._publish_concentration("spc", report)
    assert run(store)["coverage"][0]["start"] == date(2026, 11, 20)
    session._publish_concentration("spc", object())
    assert "CONCENTRATION_PUBLICATION_FAILED" in caplog.text
    assert run(store)["coverage"][0]["matched_sheets"] == 1


def test_near_constant_spc_matches_report_and_uses_iso_year(store):
    values = [1.5000000000000002, 1.5, 1.5]
    # The date belongs to ISO year 2026. Only CHAMBER routes can be compared.
    rows = [dict(point(i, v, day="2025-12-29"), main_eqp_type="EQP") for i,v in enumerate(values)]
    report = SimpleNamespace(raw_measurements_df=pd.DataFrame(rows))
    publish_inline(store, "spc", "Z517", date(2025,12,28), DAY, report)
    series = run(store)["series"]
    assert len(series) == 1 and series[0]["groups"][0]["label"] == "2026-W01"
    assert series[0]["groups"][0]["cpk"] == pytest.approx(.5 / (3 * pd.Series(values).std()))


def test_future_index_and_mismatched_scope_are_unavailable(store):
    from datetime import timedelta
    report = SimpleNamespace(raw_measurements_df=pd.DataFrame([point(0, 5)]))
    publish_inline(store, "spc", "Z517", START, DAY + timedelta(days=1), report)
    with pytest.raises(ValueError, match="No usable"):
        run(store)
    publish_inline(store, "spc", "Z517", START, DAY, report)
    target = next(store.root.rglob("ARRAY.parquet"))
    target.write_bytes(next(store.root.rglob("OLED.parquet")).read_bytes())
    with pytest.raises(ValueError, match="No usable"):
        run(store)


def test_service_enforces_group_budget_without_truncating(store):
    from src.quality_trace_domain.application.concentration.service import ResultLimit, query
    spc(store)
    with pytest.raises(ResultLimit):
        query(("Z517",), ("SPC",), ("ARRAY",), tuple(SHEETS), DAY, read=store.read,
              visible=lambda *_: True, sigma_source="sheet_mean", capability=lambda *_: (1.,1.),
              max_groups=1)


def test_mixed_factory_or_product_publications_are_rejected(store):
    report = SimpleNamespace(raw_measurements_df=pd.DataFrame([dict(point(0, 5),prod_code="other")]))
    with pytest.raises(ValueError, match="product mismatch"):
        publish_inline(store, "spc", "Z517", START, DAY, report)
    with pytest.raises(ValueError, match="shop mismatch"):
        publish_qtime(store, ("Z517",), "ARRAY", DAY, pd.DataFrame({"shop":["OLED"]}))
