from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from src.inline_domain.application.spc.sheet_membership import (
    SpcSheetMembershipUnavailable,
)
from src.inline_domain.application.spc.trace_members import (
    capability_history,
    intersect_members,
)
from src.iqc_domain.core.trace.evidence import build_index, correlate
from src.quality_trace_domain.application.history.service import query_history
from src.quality_trace_domain.core.history.events import public_event, summarize

SHEET = "L3Z66900T19"
TODAY = date(2026, 12, 14)


def test_exact_factory_intersection():
    inputs, glass = intersect_members([SHEET], "OLED", [SHEET, SHEET + "1", SHEET + "2", SHEET + "3"])
    assert inputs == [{"type": "sheet", "id": SHEET}] and glass == [SHEET + "1", SHEET + "2"]
    assert intersect_members([SHEET], "ARRAY", glass) == ([], [])
    assert intersect_members([SHEET], "TP", [SHEET]) == ([], [])
    assert intersect_members([SHEET], "ARRAY", [SHEET]) == (inputs, [])
    assert intersect_members(["short"], "ARRAY", ["short"]) == ([], [])


def test_week_filter_uses_sunday():
    from src.quality_trace_domain.core.history.window import select_window

    data = {
        "matches": [{"period": "2026-W50"}, {"occurred_at": "2026-12-11T12:00:00"}],
        "status": "hit",
        "windows": [["2026-12-07", "2026-12-13"]],
    }
    assert select_window(data, date(2026, 12, 13), TODAY)[3] == [{"period": "2026-W50"}]
    assert select_window(data, TODAY, None)[0] == "partial"


def test_atomic_iqc_index(tmp_path):
    from src.iqc_domain.infrastructure.trace.index import publish, read_index

    path = tmp_path / "index.json"
    assert publish(path, "Z517", [glass("1"), glass("2")], []) == 2
    assert len(read_index(path, "Z517")["glasses"]) == 2
    with pytest.raises(ValueError):
        read_index(path, "OTHER")
    with pytest.raises(ValueError):
        publish(path, "Z517", [], [])
    assert len(read_index(path, "Z517")["glasses"]) == 2


def test_iqc_explicit_grant_public_projection(monkeypatch, tmp_path):
    from hashlib import sha256

    from fastapi.testclient import TestClient

    from api.anomaly.main import create_app
    from api.anomaly.settings import ApiClient
    from src.iqc_domain.infrastructure.trace import index
    from src.quality_trace_domain import composition

    path = tmp_path / "glass.json"
    index.publish(path, "Z517", [glass("1"), glass("2")], [])
    monkeypatch.setattr(index, "index_path", lambda product: path)
    monkeypatch.setattr(index.ConfigLoader, "get_domain_resource_path", lambda *args: path)
    monkeypatch.setattr(composition, "hidden_row", lambda *_: False)
    workbook = {
        "__meta__": pd.DataFrame([{"products": "Z517", "status": "success", "alert_count": 1}]),
        "寿命预警": pd.DataFrame([lifetime("2026/11/1")]),
    }
    monkeypatch.setattr(composition, "BoundedWorkbookCache", lambda: lambda *_: workbook)
    key = sha256(b"test-only").hexdigest()
    caller = [ApiClient("trial", key, ("Z517",), ("OLED",))]
    app = create_app(service=object(), clients_provider=lambda: caller, enabled_products=lambda: ["Z517"])
    query = {
        "product": "Z517",
        "sheet_ids": [SHEET],
        "sections": ["trend_history"],
        "factors": ["IQC-LIFETIME"],
    }
    with TestClient(app, headers={"X-API-Key": "test-only"}) as session:
        url = "/api/v1/quality-traces/query"
        assert session.post(url, json=query).status_code == 403
        caller[0] = ApiClient("trial", key, ("Z517",), ("OLED",), ("IQC_LIFETIME",))
        assert session.get("/api/v1/sheet-anomalies").status_code == 403
        response = session.post(url, json=query)
        assert response.status_code == 200
        data = response.json()
        assert data["summary"]["matched_count"] == 1
        assert data["matches"][0]["glass_ids"] == [SHEET + "1", SHEET + "2"]
        assert not any(word in response.text for word in ("_key", "样品编号", "Flag"))
        path.unlink()
        missing = session.post(url, json=query).json()
        assert not missing["meta"]["complete"] and not missing["matches"]


def test_spc_anchors_gaps_and_factory_scope():
    week = {
        "factory": "OLED",
        "step_id": "10",
        "param_name": "X",
        "period_label": "2026-W50",
        "calendar_start": date(2026, 12, 7),
        "calendar_end": date(2026, 12, 13),
        "period_start": "2026-12-08",
        "period_end": "2026-12-11",
        "cpk": 1.2,
    }
    records = pd.DataFrame([week, dict(week, factory="TP"), dict(week, param_name="missing")])
    alerts = SimpleNamespace(
        read=lambda *a, **kw: {"records": records, "metadata": {"availability": "ready"}}
    )

    def members(**kw):
        assert kw["factory"] == "OLED" and kw["metric"] == "cpk" and kw["expected_value"] == 1.2
        assert kw["expected_period_start"] == "2026-12-08" and kw["expected_period_end"] == "2026-12-11"
        if kw["parameter_name"] == "missing":
            raise SpcSheetMembershipUnavailable()
        return [SHEET + "1", SHEET + "2", "other"]

    result = capability_history(
        "Z517", "cpk", [SHEET], ["OLED"], TODAY, alerts, SimpleNamespace(sheet_ids=members)
    )
    assert result["status"] == "partial" and result["gaps"] == [("2026-12-07", "2026-12-13")]
    assert len(result["matches"]) == 1 and result["matches"][0]["glass_ids"] == [SHEET + "1", SHEET + "2"]
    assert "other" not in str(result)


def test_only_lot_or_missing_permission_never_loads_trends():
    def fail(*a, **kw):
        pytest.fail("unexpected source")

    result = query_history(
        "Z517",
        {"sheet": (), "lot": ("001",)},
        ("trend_history",),
        ("ARRAY",),
        ("SPC", "IQC_LIFETIME"),
        TODAY,
        id_query=fail,
        trend_query=fail,
    )
    assert len(result["coverage"]) == 2 and not result["matches"]
    assert all(c["reason"] == "sheet_required" for c in result["coverage"])


def test_summary_does_not_count_clues_as_matched_ids():
    def row(key, source):
        return {
            "source": source,
            "matched_inputs": [{"type": "sheet", "id": key}],
            "factory": "OLED",
            "parameter": key,
        }

    events = [
        public_event("Z517", "trend_history", "IQC-MATERIAL", row("X", "clue")),
        public_event("Z517", "trend_history", "IQC-MATERIAL", row("Y", "official")),
    ]
    summary = summarize(events, [{"factor": "IQC-MATERIAL"}], ["trend_history"], 2)
    assert summary["matched_count"] == 1 and summary["by_factor"]["IQC-MATERIAL"]["clue"] == 1


def glass(suffix, batch="26/11/01"):
    return {"product": "Z517", "glass_id": SHEET + suffix, "batch": batch}


def lifetime(batch):
    return {
        "产品型号": "Z517",
        "蒸镀批次": batch,
        "测试画面": "W",
        "样品编号": 1,
        "指标": "效率衰减",
        "规格时间(H)": 100,
        "规格点数值": 0.9,
        "取值方式": "实测",
        "判定阈值": 0.95,
    }


def test_lifetime_conflict_missing_and_anonymity():
    rows = [lifetime("2026/11/1"), dict(lifetime("2026/11/1"), 产品型号="X")]
    for mapping in ([glass("1")], [glass("1"), glass("2"), glass("2", "26/11/02")]):
        result = correlate(build_index("Z517", mapping, []), "LIFETIME", [SHEET], rows)
        assert result["status"] == "partial" and result["matches"][0]["glass_ids"] == [SHEET + "1"]
        assert len(result["matches"]) == 1 and "样品编号" not in str(result)
    index = build_index("Z517", [glass("1"), glass("2"), glass("2")], [])
    assert correlate(index, "LIFETIME", [SHEET], rows)["matches"][0]["glass_ids"] == [
        SHEET + "1",
        SHEET + "2",
    ]
    result = correlate(
        build_index("Z517", [glass("1"), glass("2", "26/11/02")], []),
        "LIFETIME",
        [SHEET],
        rows + [lifetime("20261102")],
    )
    assert [m["glass_ids"] for m in result["matches"]] == [[SHEET + "1"], [SHEET + "2"]]
    assert correlate(index, "LIFETIME", [SHEET], [lifetime("20261102")])["status"] == "partial"


def test_material_evidence_levels():
    ng = {
        "产品型号": "Z517、X",
        "物料号": "M",
        "特性项目": "A",
        "检验时间": "2026-10-01",
        "报检日期": "2026-09-28",
        "工厂": "F",
        "物料分类": "C",
        "IQC结果": "NG",
        "COA结果": "OK",
    }
    base = {"product": "Z517", "batch": "20261101", "material": "M"}
    evidence = dict(
        base,
        consumed_lot="L1",
        wms_lot="L1",
        inspection_time="2026-10-01",
        loaded_at="2026-11-01",
        inspection_id="ABC",
        factory="F",
        request_date="2026-09-28",
    )
    for link, source in [
        (base, "clue"),
        (evidence, "official"),
        (dict(evidence, consumed_lot="L2"), "clue"),
        (dict(evidence, loaded_at="2026-09-03"), "clue"),
    ]:
        index = build_index("Z517", [glass("1"), glass("2")], [link])
        result = correlate(
            index,
            "MATERIAL",
            [SHEET],
            [dict(ng, inspection_id="ABC", wms_lot="L1"), dict(ng, 产品型号="X"), dict(ng, 物料号="M2")],
        )
        assert len(result["matches"]) == 1 and result["matches"][0]["source"] == source
        assert "L1" not in str(result) and "ABC" not in str(result)
    index = build_index("Z517", [glass("1"), glass("2")], [evidence])
    for ambiguous in [
        ng,
        dict(ng, inspection_id="XYZ", wms_lot="L1"),
        dict(ng, inspection_id="ABC", wms_lot="L2"),
    ]:
        event = correlate(index, "MATERIAL", [SHEET], [ambiguous])
        assert event["status"] == "partial" and event["matches"][0]["source"] == "clue"
    with pytest.raises(ValueError):
        build_index("Z517", [glass("1")], [dict(base, product="X")])
