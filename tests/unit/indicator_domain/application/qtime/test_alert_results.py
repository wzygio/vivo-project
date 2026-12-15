from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

from src.indicator_domain.application.qtime.alert_results import QTimeAlertResults, QTIME_ALERT_COLUMNS
from src.indicator_domain.infrastructure.qtime.alert_workbook import QTimeAlertWorkbook


AS_OF = date(2026, 10, 27)
NOW = datetime(2026, 10, 27, 10)
HEALTH = {"status": "fresh", "refreshed_at": "2026-10-27T09:30:00"}


def rows():
    return pd.DataFrame([
        dict(shop="ARRAY", prodcode="M678", f_step="100", t_step="200", step_desc=step,
             lot_id=lot, q_spec=12., wait_time=14., over_hours=2., timekey=when, flag=False)
        for lot, when, step in [
            ("LAST", "20261020100000", "PATH1"),
            ("CURRENT", "20261026100000", "PATH2"),
            ("EARLY", "20261001100000", "PATH1"),
        ]
    ])


def service(tmp_path: Path, *, clock=lambda: NOW):
    return QTimeAlertResults(QTimeAlertWorkbook(tmp_path / "qtime-alerts.xlsx"), ttl_seconds=86400, clock=clock)


def publish_all(results, frame=None):
    frame = rows() if frame is None else frame
    for shop in ("ARRAY", "OLED", "TP"):
        chosen = frame if shop == "ARRAY" else frame.iloc[:0]
        results.publish(shop, chosen, chosen, HEALTH, AS_OF)


def test_empty_alert_tables_remain_ok_when_shop_dates_differ_and_expire(tmp_path):
    results = service(tmp_path, clock=lambda: NOW + timedelta(days=5))
    for shop in ("ARRAY", "OLED", "TP"):
        source = rows() if shop == "ARRAY" else rows().iloc[:0]
        published_day = AS_OF + timedelta(days=5) if shop == "ARRAY" else AS_OF
        results.publish(shop, source, rows().iloc[:0], HEALTH, published_day)
    before = results.store.path.read_bytes()
    value = results.read("M678", AS_OF + timedelta(days=5))
    assert value["state"] == "ok"
    assert value["records"].empty
    assert results.store.path.read_bytes() == before


def test_display_initializes_missing_workbook_and_returns_ok(tmp_path, monkeypatch):
    from src.indicator_domain import composition
    results = service(tmp_path)
    monkeypatch.setattr(composition, "build_qtime_alert_results", lambda: results)
    monkeypatch.setattr(pd, "read_sql", lambda *_a, **_k: pytest.fail("Unexpected SQL"))
    value = composition.read_qtime_alert_result("M678", AS_OF)
    assert value["state"] == "ok"
    sheets = results.store.read()
    assert set(sheets) == {"__meta__", *(
        f"{kind}_{shop}" for shop in ("ARRAY", "OLED", "TP") for kind in ("alerts", "products")
    )}
    assert all(frame.empty for frame in sheets.values())


def test_display_completes_missing_shop_tables_and_preserves_published_alerts(tmp_path, monkeypatch):
    from src.indicator_domain import composition
    results = service(tmp_path)
    results.publish("ARRAY", rows(), rows(), HEALTH, AS_OF)
    with pd.ExcelWriter(results.store.path, engine="openpyxl", mode="a") as writer:
        pd.DataFrame({"note": ["preserve user notes"]}).to_excel(writer, sheet_name="notes", index=False)
    before = results.store.read()
    monkeypatch.setattr(composition, "build_qtime_alert_results", lambda: results)
    signature = composition.qtime_alert_result_signature("M678", AS_OF)
    value = composition.read_qtime_alert_result("M678", AS_OF)
    assert value["state"] == "alert"
    assert value["records"].lot_id.tolist() == ["LAST"]
    after = results.store.read()
    for name, frame in before.items():
        pd.testing.assert_frame_equal(after[name], frame)
    assert after["alerts_OLED"].empty and after["products_TP"].empty
    data = results.store.path.read_bytes()
    assert composition.qtime_alert_result_signature("M678", AS_OF) == signature
    assert results.store.path.read_bytes() == data


def test_table_initialization_does_not_overwrite_an_unreadable_existing_file(tmp_path):
    path = tmp_path / "unreadable.xlsx"
    path.write_bytes(b"unreadable-existing-data")

    def unreadable(*_args):
        raise OSError("Read blocked")

    store = QTimeAlertWorkbook(path, workbook_reader=unreadable)
    with pytest.raises(OSError, match="Read blocked"):
        store.ensure_tables()
    assert path.read_bytes() == b"unreadable-existing-data"


def test_table_initialization_rechecks_after_acquiring_publication_lock(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from src.indicator_domain.infrastructure.qtime import alert_workbook

    results = service(tmp_path)
    real_lock = alert_workbook.publication_lock
    published = []

    @contextmanager
    def producer_finishes_first(path):
        with monkeypatch.context() as producer:
            producer.setattr(alert_workbook, "publication_lock", real_lock)
            results.store.initialize_empty_template()
            publish_all(results)
            published.append(results.store.path.read_bytes())
        with real_lock(path):
            yield

    monkeypatch.setattr(alert_workbook, "publication_lock", producer_finishes_first)
    assert not results.store.ensure_tables()
    assert results.store.path.read_bytes() == published[0]
    assert results.read("M678", AS_OF)["state"] == "alert"


def test_published_reader_filters_exact_product_and_last_iso_week(tmp_path):
    results = service(tmp_path)
    publish_all(results)
    value = results.read("M678", AS_OF)
    assert value["state"] == "alert"
    assert value["records"]["lot_id"].tolist() == ["LAST"]
    assert value["alert_factories"] == ["ARRAY"]
    assert value["records"].columns.tolist() == QTIME_ALERT_COLUMNS
    assert "flag" not in value["records"]
    assert results.read("M67", AS_OF)["state"] == "ok"


def test_report_selection_preserves_rolling_window_shop_and_station_scope(tmp_path):
    results = service(tmp_path)
    results.publish("ARRAY", rows(), rows(), HEALTH, AS_OF)
    value = results.read(
        "M678", AS_OF, shops=("ARRAY",), step_descriptions=("PATH2",),
        start_date="2026-09-01", end_date="2026-10-27",
    )
    assert value["records"]["lot_id"].tolist() == ["CURRENT"]
    assert value["metadata"]["total_lots"] == 1
    assert results.read("M678", AS_OF)["state"] == "error"  # Missing other shops is not green.


def test_same_lot_across_shops_is_counted_once(tmp_path):
    results = service(tmp_path)
    for shop in ("ARRAY", "OLED", "TP"):
        source = rows().iloc[:1].assign(shop=shop)
        results.publish(shop, source, source, HEALTH, AS_OF)
    value = results.read("M678", AS_OF)
    assert value["state"] == "alert" and len(value["records"]) == 3
    assert value["metadata"]["total_lots"] == 1


def test_explicit_empty_template_is_not_a_successful_publication(tmp_path):
    results = service(tmp_path)
    assert results.store.initialize_empty_template()
    before = results.store.path.read_bytes()
    assert not results.store.initialize_empty_template()
    assert before == results.store.path.read_bytes()
    value = results.read('M678', AS_OF)
    assert value['state'] == 'ok'
    assert value['records'].empty
    assert value['metadata'].get('status') == 'initialized'
    # Templates have no invented freshness or completed-analysis timestamp.
    assert results.store.read()['__meta__'].empty
    results.publish('ARRAY', rows(), rows(), HEALTH, AS_OF)
    assert results.read('M678', AS_OF, shops=('ARRAY',))['state'] == 'alert'
    assert results.read('M678', AS_OF)['state'] == 'alert'  # Empty shops are passing.


def test_nonempty_rows_without_metadata_are_not_an_initialized_template(tmp_path):
    results = service(tmp_path)
    results.store.initialize_empty_template()
    sheets = results.store.read()
    sheets['alerts_ARRAY'] = rows().reindex(columns=QTIME_ALERT_COLUMNS)
    with pd.ExcelWriter(results.store.path) as writer:
        for name, frame in sheets.items():
            frame.to_excel(writer, sheet_name=name, index=False)
    assert results.read('M678', AS_OF)['state'] == 'error'


def test_empty_publication_is_ok_without_requiring_fresh_metadata(tmp_path):
    results = service(tmp_path)
    assert results.read("M678", AS_OF)["state"] == "error"
    publish_all(results, rows().iloc[:0])
    assert results.read("M678", AS_OF)["state"] == "ok"
    assert results.read("M678", AS_OF + timedelta(days=1))["state"] == "ok"
    expired = service(tmp_path, clock=lambda: NOW + timedelta(days=2))
    assert expired.read("M678", AS_OF)["state"] == "ok"


def test_product_with_source_but_no_alerts_is_ok(tmp_path):
    results = service(tmp_path)
    for shop in ("ARRAY", "OLED", "TP"):
        source = rows() if shop == "ARRAY" else rows().iloc[:0]
        results.publish(shop, source, rows().iloc[:0], HEALTH, AS_OF)
    assert results.read("M678", AS_OF)["state"] == "ok"


def test_publication_rejects_stale_and_preserves_existing_bytes(tmp_path):
    results = service(tmp_path)
    publish_all(results)
    before = results.store.path.read_bytes()
    with pytest.raises(ValueError, match="fresh"):
        results.publish("ARRAY", rows(), rows(), {"status": "stale"}, AS_OF)
    assert results.store.path.read_bytes() == before
    publish_all(results)
    assert results.store.path.read_bytes() == before  # Same semantic result is not rewritten.


def test_reader_is_read_only_and_source_signature_tracks_file_policy_and_expiry(tmp_path):
    results = service(tmp_path)
    publish_all(results)
    before = results.store.path.read_bytes()
    signature = results.source_signature("M678", AS_OF)
    assert results.read("M678", AS_OF)["state"] == "alert"
    assert results.store.path.read_bytes() == before
    results.policy_signature = lambda: "changed-policy"
    assert results.source_signature("M678", AS_OF) != signature
    assert results.read("M678", AS_OF)["state"] == "error"


def test_corrupt_shop_sheet_is_unavailable_without_a_query_fallback(tmp_path):
    results = service(tmp_path)
    publish_all(results)
    sheets = pd.read_excel(results.store.path, sheet_name=None)
    sheets["alerts_ARRAY"]["timekey"] = sheets["alerts_ARRAY"]["timekey"].astype(object)
    sheets["alerts_ARRAY"].loc[0, "timekey"] = "bad-time"
    with pd.ExcelWriter(results.store.path) as writer:
        for name, frame in sheets.items():
            frame.to_excel(writer, sheet_name=name, index=False)
    assert results.read("M678", AS_OF)["state"] == "error"


def test_station_decisions_change_report_matrix_and_api_without_republication(tmp_path, monkeypatch):
    from src.alert_domain.infrastructure.adapters.public_events import PublishedEventReader
    from src.alert_domain.core.shared.events import PublicEventFilter
    from app.sections.shared.alert_results import read_alert_result
    from src.indicator_domain import composition
    from src.indicator_domain.application.qtime.decoration_service import build_qtime_decoration_workbook
    from src.indicator_domain.application.qtime.service import QTimeReportService
    from src.indicator_domain.infrastructure.qtime.decoration_repository import QTimeDecorationRepository
    from src.shared_kernel.data_health import attach_data_health, make_data_health

    decisions = QTimeDecorationRepository(tmp_path / "flags.xlsx")
    results = service(tmp_path)
    results.store.legacy_decision_path = decisions.decoration_path
    results.decisions_provider = decisions.load_decisions
    results.decision_signature = lambda: decisions.decoration_path.stat().st_mtime_ns
    monkeypatch.setattr(composition, "build_qtime_alert_results", lambda **_: results)
    source = rows()

    class Data:
        def fetch_details(self, query):
            return attach_data_health(source.copy(), make_data_health(**HEALTH))

    report = QTimeReportService(Data(), decisions, constrain_display=True, alert_results=results)
    def query():
        return report.get_current_monitoring(shop="ARRAY", step_descriptions=("PATH1", "PATH2"), as_of=AS_OF)

    def change(value):
        from io import BytesIO
        from openpyxl import load_workbook
        download = build_qtime_decoration_workbook(pd.DataFrame(), decisions.load_decisions())
        book = load_workbook(BytesIO(download))
        sheet = book["决策台账"]
        for index in range(sheet.max_row, 1, -1):
            if sheet.cell(index, 3).value == "LAST":
                sheet.cell(index, 5).value = value
            else:
                sheet.delete_rows(index)
        edited = BytesIO()
        book.save(edited)
        assert report.update_decisions(edited.getvalue()).status == "success"
        return edited.getvalue()

    def check(state):
        assert read_alert_result("qtime_sheet_oos", "M678", AS_OF, shops=("ARRAY",))["state"] == state
        api = PublishedEventReader()(PublicEventFilter(product="M678", sub_domain="Q-Time", event_type="OOS"),
                                             AS_OF, ("ARRAY",))
        assert api["state"] == state and api["release_evidence"]
        assert api["records"].lot_id.tolist() == (["LAST"] if state == "alert" else [])
        assert "flag" not in api["records"]

    report.publish_alert_results(query(), "ARRAY", AS_OF)
    check("ok")
    assert decisions.load_decisions().flag.tolist() == [True, True, True]
    before = results.store.path.read_bytes()
    first_session = change(False)
    check("alert")
    assert query().details.set_index("lot_id").loc["LAST", "wait_time"] == 14.
    change("Delete")
    assert report.update_decisions(first_session).status == "error"
    check("ok")
    assert "LAST" not in query().details.lot_id.tolist()
    assert results.store.path.read_bytes() == before
    source.loc[source.lot_id.eq("LAST"), "wait_time"] = 10.
    report.publish_alert_results(query(), "ARRAY", AS_OF)
    source.loc[source.lot_id.eq("LAST"), "wait_time"] = 15.
    report.publish_alert_results(query(), "ARRAY", AS_OF)
    assert decisions.load_decisions().set_index("lot_id").loc["LAST", "flag"] == "Delete"
    check("ok")
    change(False)
    check("alert")


def test_atomic_publish_failure_preserves_old_success_and_other_shop_sheets(tmp_path, monkeypatch):
    from src.indicator_domain.application.qtime.errors import QTimeDecorationAccessError
    from src.shared_kernel.utils import excel_tools

    results = service(tmp_path)
    publish_all(results)
    original = results.store.path.read_bytes()
    monkeypatch.setattr(excel_tools.os, "replace", lambda *_: (_ for _ in ()).throw(OSError("blocked")))
    with pytest.raises(QTimeDecorationAccessError):
        results.publish("ARRAY", rows(), rows().iloc[:1], HEALTH, AS_OF)
    assert results.store.path.read_bytes() == original
    assert not list(tmp_path.glob(".*.tmp.xlsx"))


def test_legacy_publication_keeps_its_policy_and_applies_new_decisions(tmp_path, monkeypatch):
    import hashlib
    from src.indicator_domain import composition
    from src.indicator_domain.application.qtime.decoration_service import DECISION_SHEET_NAME
    from src.indicator_domain.core.qtime.decoration import DECISION_COLUMNS
    from src.indicator_domain.infrastructure.qtime.decoration_repository import QTimeDecorationRepository

    monkeypatch.setattr(composition.ConfigLoader, "get_domain_resource_path",
                        lambda _domain, key, *_args: tmp_path / f"{key}.xlsx")
    ledger_path = tmp_path / "qtime_oos_decoration.xlsx"
    ledger = rows()[DECISION_COLUMNS]
    ledger.to_excel(ledger_path, sheet_name=DECISION_SHEET_NAME, index=False)
    results = composition.build_qtime_alert_results()
    results.clock = lambda: NOW
    original_policy = results.policy_signature
    settings = ("qtime-published-v1", composition.OUTPUT_POLICY_VERSION,
                composition.ConfigLoader.get_indicator_data_exclusion(),
                composition.ConfigLoader.get_data_forward_policy().signature,
                composition.ConfigLoader.get_report_cutoff_policy().signature,
                composition.ConfigLoader.load_domain_config("indicator_domain", "qtime").get("qtime", {}),
                composition._qtime_decision_signature())
    results.policy_signature = lambda: hashlib.sha256(repr(settings).encode()).hexdigest()
    results.publish("ARRAY", rows(), rows(), HEALTH, AS_OF)
    before = results.store.path.read_bytes()
    results.policy_signature = original_policy
    assert results.read("M678", AS_OF, shops=("ARRAY",))["state"] == "alert"
    repository = QTimeDecorationRepository(ledger_path)
    for flag, state in [("Delete", "ok"), (True, "ok"), (False, "alert")]:
        repository.save_decisions(ledger.iloc[:1].assign(flag=flag))
        assert results.read("M678", AS_OF, shops=("ARRAY",))["state"] == state
    assert results.store.path.read_bytes() == before


@pytest.mark.parametrize("empty_tp", [False, True])
def test_snapshot_refresh_cli_replaces_outdated_publication_with_readable_results(tmp_path, empty_tp):
    from src.indicator_domain.application.qtime.cached_monitoring import get_qtime_cached_funcs
    from src.indicator_domain.application.qtime.dtos import QTimeStepOption
    from src.indicator_domain.application.qtime.ports import QTimeSnapshotRefresh
    from src.indicator_domain.application.qtime.service import QTimeReportService
    from src.shared_kernel.data_health import attach_data_health, make_data_health
    from tools.refresh_qtime_snapshots import main

    results = service(tmp_path)
    results.publish("ARRAY", rows(), rows(), HEALTH, AS_OF - timedelta(days=1))
    assert results.read("M678", AS_OF, shops=("ARRAY",))["state"] == "error"

    class DataPort:
        def refresh_snapshot(self, shop, *, as_of=None):
            count = 0 if empty_tp and shop == "TP" else 3
            return QTimeSnapshotRefresh(shop, count, True, "2026-09-01", "2026-10-28", HEALTH["refreshed_at"])

        def list_step_options(self, shop):
            if empty_tp and shop == "TP":
                raise AssertionError("Fresh empty shop must not query station options")
            return (QTimeStepOption("PATH1", "100", "200"), QTimeStepOption("PATH2", "100", "200"))

        def fetch_details(self, query):
            return attach_data_health(
                rows().assign(shop=query.shop), make_data_health(**HEALTH),
            )

    class Decisions:
        decoration_path = tmp_path / "decisions.xlsx"

        def load_decisions(self):
            return rows()[["prodcode", "step_desc", "lot_id", "timekey", "flag"]]

    Decisions.decoration_path.touch()
    results.store.legacy_decision_path = Decisions.decoration_path
    report = QTimeReportService(DataPort(), Decisions(), alert_results=results)
    for cached in get_qtime_cached_funcs():
        cached.clear()
    try:
        assert main(["--as-of", AS_OF.isoformat()], service_factory=lambda: report) == 0
        value = results.read("M678", AS_OF)
        assert value["state"] == "alert"
        assert len(value["records"]) == (2 if empty_tp else 3)
        assert value["alert_factories"] == (["ARRAY", "OLED"] if empty_tp else ["ARRAY", "OLED", "TP"])
        assert value["metadata"]["total_lots"] == 1
    finally:
        for cached in get_qtime_cached_funcs():
            cached.clear()
