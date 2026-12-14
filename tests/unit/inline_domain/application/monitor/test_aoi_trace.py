"""AOI membership must identify actual observations, including real zeros."""
from datetime import date
from functools import partial

import pandas as pd
import pytest

from src.inline_domain.application.monitor.aoi_trace import query_history
from src.inline_domain.application.monitor.trend_alert_results import TrendAlertResults
from src.inline_domain.core.shared.aoi_trace import attach_members, day_index, project_match
from src.inline_domain.infrastructure.monitor.aoi_trace_index import day_path, load_day, save_day
from src.inline_domain.infrastructure.monitor.trend_alert_workbook import TrendAlertWorkbook
from src.shared_kernel.infrastructure.api_workbook_cache import BoundedWorkbookCache
from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets

DAY = date(2026, 12, 13)
REF = date(2026, 12, 14)
SHEET = "ABCDEFGHI01"


def frames(scope="aoi_tt", factory="ARRAY"):
    base = {"prod_code": "P", "factory": factory, "step_id": "A20"}
    name = "tt_name" if scope == "aoi_tt" else "rs_code"
    details = pd.DataFrame([
        dict(base, **{name: param}, sheet_id=sheet, start_time=stamp, particle_size=size, tt_qty=0, code_qty=0)
        for sheet, param, stamp, size in [
            (SHEET, "a", DAY, "Total"), (SHEET + "1", "a", DAY, "Total"),
            ("OTHER", "b", DAY, "Total"), ("HISTORY", "a", "2026-12-12", "Total"),
            ("SIZE", "a", DAY, "S"),
        ]
    ])
    evaluation = pd.DataFrame([dict(base, **{name: "a"}, target_date=str(DAY), is_alert=True,
        daily_alert=True, daily_evaluable=True, target_density=3., previous_density=2.,
        previous_date="2026-12-12", baseline_density=1., target_sheet_qty=10,
        two_days_before_date="2026-12-11", two_days_before_density=1.,
        valid_days=3, baseline_days=1)])
    return evaluation, details


@pytest.mark.parametrize("scope", ["aoi_tt", "aoi_rs"])
@pytest.mark.parametrize("factory", ["ARRAY", "OLED", "TP"])
def test_member_requires_same_day_parameter_and_exact_object(scope, factory):
    evaluation, details = frames(scope, factory)
    payload = day_index("P", scope, REF, evaluation, details, "rules", "version")
    item, = payload["events"]
    assert "OTHER" not in item["ids"] and "HISTORY" not in item["ids"]
    if scope == "aoi_tt":
        assert "SIZE" not in item["ids"]
    hit = project_match(item, str(DAY), "official", {SHEET})
    assert hit["matched_inputs"] == [{"type": "sheet", "id": SHEET}]
    assert hit["glass_ids"] == ([] if factory == "ARRAY" else [SHEET + "1"])
    assert project_match(item, str(DAY), "official", {"OTHER", "HISTORY"}) is None


def test_changed_members_change_fingerprint_and_empty_has_coverage():
    frame, details = frames()
    before = day_index("P", "aoi_tt", REF, frame, details, "rules", "version")
    details.loc[0, "sheet_id"] = "ABC"
    assert before != day_index("P", "aoi_tt", REF, frame, details, "rules", "version")
    empty = day_index("P", "aoi_tt", REF, frame.iloc[:0], details, "rules", "version")
    assert empty["events"] == [] and empty["target_date"] == str(DAY)


@pytest.fixture
def publisher(tmp_path):
    store = TrendAlertWorkbook(tmp_path / "ledger.xlsx", trace_root=tmp_path, reader=BoundedWorkbookCache())
    return TrendAlertResults(store, scope="aoi_tt", ttl_seconds=7200, policy="rules")


def read(publisher, *sheets):
    return query_history("P", "aoi_tt", sheets or (SHEET,), ("ARRAY",), REF, publisher,
                         partial(load_day, publisher.store.trace_root))


def test_publish_replaces_equal_metric_changed_members_and_repairs_damage(publisher, tmp_path):
    evaluation, details = frames()
    publisher.publish("P", REF, attach_members("aoi_tt", REF, evaluation, details, "abc"))
    result = read(publisher)
    assert result["status"] == "partial"
    assert result["windows"] == [[str(DAY), str(DAY)]]
    assert result["gaps"] == [["2026-11-16", "2026-12-12"]]
    assert result["matches"][0]["source"] == "official"
    assert "ids" not in result["matches"][0]
    details.loc[0, "sheet_id"] = "ABCDEFGHI02"
    publisher.publish("P", REF, attach_members("aoi_tt", REF, evaluation, details, "abc"))
    assert not read(publisher)["matches"]
    assert len(read(publisher, "ABCDEFGHI02")["matches"]) == 1
    path = day_path(tmp_path, "official", "aoi_tt", "P", str(DAY))
    path.write_text("{}", encoding="utf-8")
    assert read(publisher, "ABCDEFGHI02")["status"] == "unavailable"
    publisher.publish("P", REF, evaluation)
    assert len(read(publisher, "ABCDEFGHI02")["matches"]) == 1


@pytest.mark.parametrize("decision", [True, "Delete", ""])
def test_replay_never_revives_retracted_hit(publisher, tmp_path, decision):
    evaluation, details = frames()
    save_day(tmp_path, "replay", day_index("P", "aoi_tt", REF, evaluation, details, "rules", "v"))
    publisher.publish("P", REF, attach_members("aoi_tt", REF, evaluation, details, "abc"))
    ledger = publisher.store.path
    rows = read_workbook_sheets(ledger)["P"]
    assert replace_workbook_sheets(ledger, {"P": rows.assign(flag=decision)}).written
    assert read(publisher)["matches"] == []
    # Also test a same-day missing indicator, leaving its old decision intact.
    publisher.publish("P", REF, pd.DataFrame())
    assert read(publisher)["matches"] == []


def test_replay_has_separate_coverage_and_conflicting_indices_fail_closed(publisher, tmp_path):
    evaluation, details = frames()
    publisher.publish("P", REF, attach_members("aoi_tt", REF, evaluation, details, "abc"))
    old = evaluation.assign(target_date="2026-12-12", previous_date="2026-12-11")
    replay = day_index("P", "aoi_tt", DAY, old, details.assign(start_time="2026-12-12"),
                       "rules", "version")
    before = publisher.store.signature()
    save_day(tmp_path, "replay", replay)
    save_day(tmp_path, "replay", replay)
    hits = read(publisher)["matches"]
    assert [r["source"] for r in hits] == ["replay", "official"]
    assert publisher.store.signature() == before
    save_day(tmp_path, "replay", dict(replay, policy="old"))
    assert [r["source"] for r in read(publisher)["matches"]] == ["official"]
    recovered = evaluation.assign(is_alert=False, daily_alert=False)
    recovered.attrs.clear()
    publisher.publish("P", REF, recovered)
    assert not read(publisher)["matches"]


def test_offline_inputs_cutoff_and_coverage(monkeypatch):
    from src.inline_domain.infrastructure.monitor.aoi_replay_inputs import ReplayInputs
    from src.shared_kernel.config import ConfigLoader

    inputs = ReplayInputs.__new__(ReplayInputs)
    inputs.forward = ConfigLoader.get_data_forward_policy()
    inputs.frames = [pd.DataFrame({"start_time": pd.to_datetime([
        "2026-11-30 23:00", "2026-12-14 12:00", "2026-12-14 12:01",
    ])})]
    inputs.metadata = [dict(covered_from="2026-09-01", covered_through="2026-12-14")]
    from src.shared_kernel.report_cutoff import ReportCutoffPolicy
    monkeypatch.setattr(ConfigLoader, "get_report_cutoff_policy", lambda: ReportCutoffPolicy())
    visible, = inputs.window(date(2026, 11, 1), REF)
    assert len(visible) == 2
    inputs.metadata[0]["covered_from"] = "2026-12-01"
    with pytest.raises(ValueError, match="window"):
        inputs.window(date(2026, 11, 1), REF)


def test_replay_uses_actual_rs_detail_not_station_passes(tmp_path):
    from types import SimpleNamespace
    from tools.replay_aoi_traces import replay_day

    details = pd.DataFrame([
        dict(factory="ARRAY", prod_code="P", step_id="A20", rs_code="A", code_qty=quantity,
             lot_id="L", sheet_id=SHEET, start_time=pd.Timestamp(day))
        for day, quantity in [("2026-12-09", 1), ("2026-12-12", 2), ("2026-12-13", 4)]
    ])
    passed = pd.concat([details, details.assign(sheet_id="NO_PARAMETER")])
    inputs = SimpleNamespace(product="P", scope="aoi_rs", specs=pd.DataFrame(),
                             window=lambda *_: [details, passed], offline=True)
    result = replay_day(inputs, SimpleNamespace(path=tmp_path / "none.xlsx"), REF, "v", "rules")
    item, = result["events"]
    assert item["ids"] == [SHEET]
    assert item["target_sheet_qty"] == 2
    assert item["target_density"] == 2.0
    assert not list(tmp_path.iterdir())


def test_snapshot_only_scope_is_explicit(publisher, tmp_path):
    frame, details = frames()
    publisher.publish("P", REF, pd.DataFrame())
    frame = frame.assign(target_date="2026-12-12", previous_date="2026-12-11")
    replay = day_index("P", "aoi_tt", DAY, frame, details.assign(start_time="2026-12-12"),
                       "rules", "version")
    replay.update(factories=["ARRAY"], spec_source="verified_snapshot")
    save_day(tmp_path, "replay", replay)
    assert read(publisher)["reason"] == "snapshot_specifications"
    result = query_history("P", "aoi_tt", [SHEET], ("ARRAY", "TP"), REF, publisher,
                           partial(load_day, tmp_path), release_replay=False)
    assert not result["matches"] and result["reason"] == "factory_coverage_incomplete"


def test_tt_replay_applies_cutoff_before_reinspection(tmp_path):
    from types import SimpleNamespace
    from tools.replay_aoi_traces import replay_day

    # A single late measurement must not replace the valid T measurement.
    details = pd.DataFrame([
        dict(factory="ARRAY", prod_code="P", step_id="A20", param_name="A", param_value=quantity,
             lot_id="L", sheet_id=sheet, site_name="site", start_time=pd.Timestamp(day))
        for day, quantity, sheet in [("2026-12-09", 1, "H1"), ("2026-12-12", 2, "H2"),
                                     ("2026-12-13", 4, SHEET), ("2026-12-14 12:01", 5, SHEET)]
    ])
    from src.inline_domain.infrastructure.monitor.aoi_replay_inputs import ReplayInputs
    from src.shared_kernel.config import ConfigLoader
    inputs = ReplayInputs.__new__(ReplayInputs)
    inputs.scope, inputs.product = "aoi_tt", "P"
    inputs.specs = pd.DataFrame([dict(prod_code="P", step_id="A20", param_name="A", usl=100., ucl=100.)])
    inputs.frames, inputs.forward = [details], ConfigLoader.get_data_forward_policy()
    inputs.metadata = [dict(covered_from="2026-09-01", covered_through="2026-12-14")]
    port = SimpleNamespace(path=tmp_path / "none.xlsx", load_alert_decisions=lambda *_: pd.DataFrame())
    result = replay_day(inputs, port, REF, "v", "rules")
    item, = result["events"]
    assert item["ids"] == [SHEET]
    assert not list(tmp_path.iterdir())


def test_spec_metadata_guard_precedes_bounded_business_read(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from src.inline_domain.infrastructure.monitor.aoi_replay_inputs import read_specs

    log = []
    fields = ["prod_code", "step_id", "param_name", "usl", "ucl", "interface_time"]
    def execute(statement, *args):
        log.append(str(statement))
        rows = [dict(attname=k, datatype="timestamp" if k == "interface_time" else "varchar",
                     relkind="r", reltuples=100, relpages=5) for k in fields]
        return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: rows))
    engine = SimpleNamespace(connect=lambda: nullcontext(SimpleNamespace(execute=execute)))

    def read_sql(statement, conn, params):
        assert "pg_catalog.pg_class" in log[-1] and "READ ONLY" in log[0]
        assert "interface_time <=" in str(statement) and "LIMIT 2501" in str(statement)
        assert "prod_code=:product" in str(statement) and params["product"] == "P"
        return pd.DataFrame({"usl": ["10"]})

    monkeypatch.setattr(pd, "read_sql", read_sql)
    assert read_specs(engine, "P", "aoi_tt").usl.iloc[0] == 10
    fields.pop()
    with pytest.raises(ValueError, match="Unverified"):
        read_specs(engine, "P", "aoi_tt")
