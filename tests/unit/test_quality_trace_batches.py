"""Sheet batch ranking, verified Glass evidence and publication safety."""

from datetime import date

import pytest

from src.iqc_domain.infrastructure.trace import index
from src.quality_trace_domain.core.history.evaporation import resolve_batches
from src.quality_trace_domain.infrastructure.history import evaporation as source

SHEET = "L3Z66900T19"
START = date(2026, 11, 1)
END = date(2026, 11, 30)


def test_latest_batch_by_product_and_sheet_keeps_only_observed_halves():
    rows = [
        ("P1", SHEET + "1", "26/11/01ABC", "20261101"),
        ("P1", SHEET + "2", "26/11/02ABC", "20261102"),
        ("P1", SHEET + "1", "26/11/02DEF", "20261102"),
        ("P2", SHEET + "1", "26/11/05ABC", "20261105"),
        ("P2", SHEET + "2", "26/11/04ZZZ", "20261105"),
        ("P2", SHEET + "1", None, "20261105"),
    ]
    result = resolve_batches(rows)
    assert result == {
        "P1": {SHEET + "1": "26/11/02", SHEET + "2": "26/11/02"},
        "P2": {SHEET + "1": "26/11/05"},
    }
    assert resolve_batches(reversed(rows)) == result


def test_latest_empty_lot_never_revives_an_older_batch():
    rows = [("P", SHEET + "1", "26/11/01AAA", "20261101"), ("P", SHEET + "2", None, "20261102")]
    assert resolve_batches(rows) == {}


def test_changed_half_does_not_use_an_older_matching_record():
    rows = [
        ("P", SHEET + "1", "26/11/01A", "20261101"),
        ("P", SHEET + "1", "26/11/02A", "20261102"),
        ("P", SHEET + "2", "26/11/01B", "20261103"),
    ]
    assert resolve_batches(rows) == {"P": {SHEET + "2": "26/11/01"}}


def test_timekey_window_and_read_only_bindings():
    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def execute(self, stmt, args=None):
            sql = str(stmt)
            if args is None:
                commands.append(sql)
                return
            assert "mdw.spot_glass_batch_info" in sql
            assert "timekey >= :start" in sql and "timekey < :stop" in sql
            assert "productcode IN" in sql and "P1" not in sql
            assert args == {"start": "20261101", "stop": "20261201", "products": ("P1",)}
            return [("P1", SHEET + "2", "26/11/02AAA", "20261103")]

    from types import SimpleNamespace

    commands = []
    engine = SimpleNamespace(connect=Connection)
    assert source.load_batches(engine, ("P1",), START, END) == {"P1": {SHEET + "2": "26/11/02"}}
    assert commands[0] == "SET TRANSACTION READ ONLY"
    assert "statement_timeout" in commands[1]
    with pytest.raises(ValueError):
        source.load_batches(engine, ("P1",), END, START)


def test_automated_publication_is_atomic_and_never_replaces_csv(tmp_path):
    path = tmp_path / "P1.json"
    mapping = {SHEET + "1": "26/11/01"}
    assert index.publish_batches(path, "P1", mapping, START, END) == 1
    assert index.read_index(path, "P1")["glasses"] == {SHEET + "1": ["2026-11-01"]}
    original = path.read_bytes()
    with pytest.raises(ValueError):
        index.publish_batches(path, "P1", {SHEET + "1": "bad"}, START, END)
    assert path.read_bytes() == original
    assert index.publish_batches(path, "P1", {SHEET + "2": "26/11/05"}, START, END) == 1
    assert index.read_index(path, "P1")["glasses"] == {SHEET + "2": ["2026-11-05"]}
    index.publish(
        path,
        "P1",
        [{"product": "P1", "glass_id": SHEET + "2", "batch": "26/11/02"}],
        [{"product": "P1", "batch": "26/11/02", "material": "M1"}],
    )
    manual = path.read_bytes()
    assert index.publish_batches(path, "P1", mapping, START, END) is None
    assert path.read_bytes() == manual


def test_offline_refresh_uses_one_year_per_product_and_feeds_both_factors(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from src.iqc_domain import composition as iqc
    from src.quality_trace_domain import composition
    from src.shared_kernel.infrastructure import db_handler

    def load(engine, products, start, end):
        assert products == ("P1", "P2") and start == date(2025, 12, 1) and end == END
        return {"P1": {SHEET + "1": "26/11/15", SHEET + "2": "26/11/15"}}

    monkeypatch.setattr(index, "index_path", lambda product: tmp_path / (product + ".json"))
    monkeypatch.setattr(db_handler, "DatabaseManager", lambda: SimpleNamespace(engine=object()))
    monkeypatch.setattr(source, "load_batches", load)
    assert composition.refresh_evaporation_batches(("P1", "P2"), END) == {"P1": 2, "P2": 0}
    assert not index.index_path("P2").exists()
    monkeypatch.setattr(db_handler, "DatabaseManager", lambda: pytest.fail("online database access"))
    row = {
        "产品型号": "P1",
        "蒸镀批次": "20261115",
        "规格点数值": 2,
        "判定阈值": 3,
        "测试画面": "W",
        "指标": "X",
        "规格时间(H)": 10,
        "取值方式": "实测",
        "样品编号": "internal",
    }
    monkeypatch.setattr(
        index, "public_alerts", lambda product, kind, reader: ([row] if kind == "LIFETIME" else [], [])
    )
    hit = iqc.query_iqc("P1", "LIFETIME", [SHEET], None)
    assert hit["status"] == "hit" and hit["matches"][0]["period"] == "2026-11-15"
    assert hit["matches"][0]["glass_ids"] == [SHEET + "1", SHEET + "2"]
    assert iqc.query_iqc("P1", "MATERIAL", [SHEET], None)["reason"] == "material_unverified"
    assert iqc.query_iqc("P2", "LIFETIME", [SHEET], None)["reason"] == "no_batch_evidence"


def test_trace_failure_is_logged_without_disclosing_data_or_blocking_alerts(monkeypatch, caplog):
    from api.inspection.producers_auxiliary import _refresh_trace_batches
    from src.quality_trace_domain import composition

    def fail(*args):
        raise OSError("private diagnostic")

    monkeypatch.setattr(composition, "refresh_evaporation_batches", fail)
    _refresh_trace_batches(("P1",), END)
    assert "IQC_TRACE_BATCH_REFRESH_FAILED cause=OSError" in caplog.text
    assert "private diagnostic" not in caplog.text


def test_lifetime_publication_refreshes_batch_index_after_success(monkeypatch):
    from types import SimpleNamespace

    from api.inspection import producers_auxiliary as producers
    from src.iqc_domain import composition as iqc
    from src.iqc_domain.application.lifetime import alert_publication as alerts

    calls = []
    store = SimpleNamespace(reserve_sample_numbers=object())
    service = SimpleNamespace(get_report=lambda **kwargs: object())
    monkeypatch.setattr(iqc, "load_lifetime_specs", dict)
    monkeypatch.setattr(iqc, "build_lifetime_alert_store", lambda: store)
    monkeypatch.setattr(iqc, "build_lifetime_service", lambda **kwargs: service)

    def publish(*args, **kwargs):
        calls.append("published")
        return []

    monkeypatch.setattr(alerts, "publish_lifetime_alerts", publish)
    monkeypatch.setattr(producers, "_refresh_trace_batches", lambda *args: calls.append(args))
    assert producers._produce_lifetime(("P1",), END) == 0
    assert calls == ["published", (("P1",), END)]


def test_iqc_publication_retry_is_limited_to_one_reread():
    from src.quality_trace_domain.infrastructure.history.publications import read_trend
    from src.shared_kernel.infrastructure.api_workbook_cache import WorkbookVersionError

    attempts = []

    def changed(factor):
        attempts.append(factor)
        raise WorkbookVersionError("changed")

    assert read_trend(changed, "IQC-LIFETIME") == {
        "status": "unavailable",
        "reason": "source_changed",
        "matches": [],
    }
    assert attempts == ["IQC-LIFETIME"] * 2
