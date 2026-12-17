from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

from src.yield_domain.application.alert_publication import generate_yield_alert_publications
from src.yield_domain.application.alert_results import YieldAlertResults
from src.yield_domain.application.errors import YieldWarningSheetMissing
from src.yield_domain.infrastructure.alert_result_workbooks import YieldAlertWorkbookStore

DAY = date(2026, 10, 20)
NOW = datetime(2026, 10, 20, 10, tzinfo=timezone(timedelta(hours=8)))
HEALTH = {"status": "fresh", "refreshed_at": NOW.isoformat()}


def results(tmp_path):
    return YieldAlertResults(YieldAlertWorkbookStore({"lot": tmp_path / "lots.xlsx",
        "trend": tmp_path / "trends.xlsx"}), policy_signature=lambda product: "v1",
        ttl_seconds=43200, clock=lambda: NOW)


class Analysis:
    @staticmethod
    def get_weekly_lots(*args, **kwargs):
        return {"2026-W42": ["L1"]}

    @staticmethod
    def get_data_health(*args, **kwargs):
        return HEALTH

    @staticmethod
    def get_mwd_trend_data(*args, **kwargs):
        return {"weekly": pd.DataFrame({"defect_group": ["G", "G"],
            "total_panels": [2000, 2000],
            "time_period": ["2026-W41", "2026-W42"], "defect_rate": [0.001, 0.02]})}

    @staticmethod
    def get_code_level_trend_data(*args, **kwargs):
        return {}

    @staticmethod
    def get_lot_defect_rates(*args, **kwargs):
        return {"code_level_details": {"D1": pd.DataFrame([{
            "lot_id": "L1", "warehousing_time": "20261015", "defect_desc": "D1",
            "defect_rate": 0.02, "defect_panel_count": 2, "array_input_time": "20261001",
        }])}}

    @staticmethod
    def load_static_warning_lines(*args, **kwargs):
        return {"D1": {"upper": 0.01}}


def generate(tmp_path, analysis=Analysis, **options):
    return generate_yield_alert_publications(
        analysis=analysis, publisher=results(tmp_path),
        config=SimpleNamespace(data_source=SimpleNamespace(product_code="P1")), product_dir=tmp_path,
        cache_context={"analysis_start_date": "2026-07-01", "analysis_end_date": str(DAY),
            "modifier_signature": "m1", "warning_signature": "w1", "rate_override_signature": "r1"},
        trend_signature="t1", lot_signature="l1", db_manager=None, **options,
    )


def test_producer_reuses_existing_rules_and_no_unrelated_sheet_mapping_dependency(tmp_path, monkeypatch):
    from src.shared_kernel.config import ConfigLoader

    monkeypatch.setattr(ConfigLoader, "get_default_decoration_flag",
                        {"yield_lot": True, "yield_trend": False}.__getitem__)
    outcome = generate(tmp_path)
    assert not outcome["errors"]
    assert outcome["lot_records"][0]["超规 Lot ID"] == "L1"
    assert outcome["trend_records"][0]["period_scope"] == "weekly"
    assert results(tmp_path).read("P1", "lot", DAY).status == "ready"
    assert results(tmp_path).read("P1", "trend", DAY).status == "ready"
    assert results(tmp_path).read("P1", "trend", DAY).release_records.iloc[0]["lot_ids"] == '["L1"]'


def test_lot_publication_reads_configured_mapping_again_and_preserves_release_decision(tmp_path, monkeypatch):
    import yaml
    from src.shared_kernel.config import ConfigLoader
    from src.shared_kernel.utils.excel_tools import replace_workbook_sheets

    class Grouped(Analysis):
        @staticmethod
        def get_lot_defect_rates(*args, **kwargs):
            frame = Analysis.get_lot_defect_rates()['code_level_details']['D1']
            return {'code_level_details': {'Array_Line': frame.assign(defect_group='Array_Line')}}

    domain = tmp_path / 'config/domain/yield_domain'
    domain.mkdir(parents=True)
    domain.with_suffix('.yaml').write_text('submodules: [shared]\n', encoding='utf-8')
    policy_path = domain / 'shared.yaml'
    policy_path.write_text(yaml.safe_dump({'defect_group_factory_mapping': {'Array_Line': 'ARRAY'}}), encoding='utf-8')
    monkeypatch.setattr(ConfigLoader, 'get_project_root', staticmethod(lambda: tmp_path))
    publisher = results(tmp_path)
    publisher.lot_factory_mapping = ConfigLoader.get_yield_lot_factory_mapping

    def produce():
        return generate_yield_alert_publications(
            analysis=Grouped, publisher=publisher,
            config=SimpleNamespace(data_source=SimpleNamespace(product_code='P1')), product_dir=tmp_path,
            cache_context={'analysis_start_date': '2026-10-01', 'analysis_end_date': str(DAY),
                           'modifier_signature': 'm1', 'warning_signature': 'w1', 'rate_override_signature': 'r1'},
            trend_signature='t1', lot_signature='l1', db_manager=None, kinds=('lot',),
        )

    assert not produce()['errors']
    path = publisher.store.paths['lot']
    assert pd.read_excel(path, sheet_name='P1')['factory'].tolist() == ['ARRAY']
    flags = pd.read_excel(path, sheet_name='P1').assign(flag=False)
    assert replace_workbook_sheets(path, {'P1': flags}).written
    policy_path.write_text(yaml.safe_dump({'defect_group_factory_mapping': {'Array_Line': 'OLED'}}), encoding='utf-8')
    assert not produce()['errors']
    published = publisher.read('P1', 'lot', DAY)
    assert published.records['defect_group'].tolist() == ['Array_Line']
    assert published.records['factory'].tolist() == ['OLED']
    assert published.release_records['flag'].tolist() == [False]


def test_trend_publishes_even_when_lot_calculation_fails(tmp_path):
    class Fails(Analysis):
        @staticmethod
        def get_lot_defect_rates(*args, **kwargs):
            raise RuntimeError("internal details must not be persisted")
    outcome = generate(tmp_path, Fails)
    assert set(outcome["errors"]) == {"lot"}
    assert results(tmp_path).read("P1", "trend", DAY).status == "ready"
    assert results(tmp_path).read("P1", "lot", DAY).status == "failed"


def test_fresh_empty_source_publishes_zero_records_after_cache_hit(tmp_path):
    class Empty(Analysis):
        get_mwd_trend_data = staticmethod(lambda *a, **k: {})
        get_code_level_trend_data = staticmethod(lambda *a, **k: {})
        get_lot_defect_rates = staticmethod(lambda *a, **k: None)
        get_modified_panel_details = staticmethod(lambda *a, **k: pd.DataFrame())

        @staticmethod
        def load_static_warning_lines(*args, **kwargs):
            raise ValueError("Warning worksheet missing")

    outcome = generate(tmp_path, Empty)
    assert not outcome["errors"]
    assert results(tmp_path).read("P1", "lot", DAY).status == "no_data"
    assert results(tmp_path).read("P1", "trend", DAY).status == "no_data"


def test_inspection_requires_warning_lines_when_panel_data_exists(tmp_path):
    class NoLimits(Analysis):
        get_lot_defect_rates = staticmethod(lambda *a, **k: None)
        get_modified_panel_details = staticmethod(lambda *a, **k: pd.DataFrame({"panel_id": ["P1"]}))
        load_static_warning_lines = staticmethod(lambda *a, **k: {})

    outcome = generate(tmp_path, NoLimits, require_lot_warning_lines=True)

    assert set(outcome["errors"]) == {"lot"}
    assert results(tmp_path).read("P1", "lot", DAY).status == "failed"
    assert results(tmp_path).read("P1", "trend", DAY).status == "ready"


def test_lot_publishes_even_when_trend_fails(tmp_path):
    class Fails(Analysis):
        @staticmethod
        def get_mwd_trend_data(*args, **kwargs):
            raise RuntimeError("trend unavailable")
    outcome = generate(tmp_path, Fails)
    assert set(outcome["errors"]) == {"trend"}
    assert results(tmp_path).read("P1", "lot", DAY).status == "ready"
    assert results(tmp_path).read("P1", "trend", DAY).status == "failed"


def test_missing_product_warning_sheet_preserves_the_reason_for_the_weekly_report(tmp_path):
    class NoWarningSheet(Analysis):
        @staticmethod
        def get_lot_defect_rates(*args, **kwargs):
            raise YieldWarningSheetMissing

    outcome = generate(tmp_path, NoWarningSheet)

    assert outcome["errors"] == {"lot": YieldWarningSheetMissing.code}
    assert results(tmp_path).read("P1", "trend", DAY).status == "ready"
    lot = results(tmp_path).read("P1", "lot", DAY)
    assert (lot.status, lot.metadata["error_code"]) == ("failed", YieldWarningSheetMissing.code)


def test_publication_keeps_full_lot_window_and_history_without_changing_page_results(tmp_path):
    class History(Analysis):
        @staticmethod
        def get_lot_defect_rates(*args, **kwargs):
            frame = Analysis.get_lot_defect_rates()["code_level_details"]["D1"]
            old = frame.assign(lot_id="OLD", warehousing_time="20260810")
            current = frame.assign(lot_id="CURRENT", warehousing_time="20261020")
            return {"code_level_details": {"D1": pd.concat([old, frame, current], ignore_index=True)}}

        @staticmethod
        def get_mwd_trend_data(*args, **kwargs):
            return {"monthly": pd.DataFrame({"defect_group": ["G"] * 3,
                "time_period": ["2026-08", "2026-09", "2026-10"],
                "defect_rate": [.001, .02, .001]}),
                "weekly": pd.DataFrame({"defect_group": ["G"] * 3,
                    "total_panels": [2000] * 3,
                    "time_period": ["2026-W40", "2026-W41", "2026-W42"],
                    "defect_rate": [.001, .02, .001]})}

    outcome = generate(tmp_path, History)
    assert not outcome["errors"]
    assert [row["超规 Lot ID"] for row in outcome["lot_records"]] == ["L1"]
    assert outcome["total_recent_lots"] == 1
    published = pd.read_excel(tmp_path/"lots.xlsx", sheet_name="P1")
    assert set(published["超规 Lot ID"]) == {"OLD", "L1", "CURRENT"}
    assert results(tmp_path).read("P1", "lot", DAY).metadata["coverage_start"] == "2026-07-01"
    history = pd.read_excel(tmp_path/"trends.xlsx", sheet_name="P1")
    assert history["time_period"].tolist() == ["2026-W41"]
    assert history["period_scope"].tolist() == ["weekly"]
    assert not history["is_current"].any()
    assert outcome["trend_records"] == []
    assert results(tmp_path).read("P1", "trend", DAY).records.empty


def test_prior_period_is_only_a_baseline_for_selected_publication_window(tmp_path):
    class History(Analysis):
        @staticmethod
        def get_mwd_trend_data(*args, **kwargs):
            return {"weekly": pd.DataFrame({"defect_group":["G"]*5,
                "total_panels":[2000]*5,
                "time_period":["2026-W29","2026-W30","2026-W31","2026-W32","2026-W33"],
                "defect_rate":[.001,.02,.04,.001,.02]})}
    outcome = generate_yield_alert_publications(analysis=History,publisher=results(tmp_path),
        config=SimpleNamespace(data_source=SimpleNamespace(product_code="P1")),product_dir=tmp_path,
        cache_context={"analysis_start_date":"2026-07-01","analysis_end_date":str(DAY),
            "modifier_signature":"m","warning_signature":"w","rate_override_signature":"r"},
        trend_signature="t",lot_signature="l",db_manager=None,publication_start_date="2026-08-01")
    assert not outcome["errors"]
    frame = pd.read_excel(tmp_path/'trends.xlsx',sheet_name='P1')
    # W30 ends before August; W31 intersects August 1 and remains included.
    assert frame['time_period'].tolist() == ['2026-W31','2026-W33']
    assert frame['is_current'].tolist() == [False,True]
    assert results(tmp_path).read('P1','trend',DAY).metadata['coverage_start'] == '2026-08-01'


def test_history_uses_full_iso_week_series_and_skips_monthly_history():
    from src.yield_domain.application.alert_service import AlertService
    from src.yield_domain.application.alert_publication import _trend_period_overlaps
    full=pd.DataFrame({'defect_group':['G']*4,'time_period':['2026-07月','2026-08月','2026-09月','2026-10月'],
                       'defect_rate':[.001,.02,.001,.02]})
    weekly = full.assign(time_period=['2026-W39', '2026-W40', '2026-W41', '2026-W42'], total_panels=2000)
    records=AlertService.get_dashboard_alert_history({'monthly':full.iloc[-3:],'monthly_full':full,
        'weekly':weekly.iloc[-3:], 'weekly_full':weekly},{})
    assert [row['time_period'] for row in records] == ['2026-W40','2026-W42']
    assert {row['period_scope'] for row in records} == {'weekly'}
    assert all(_trend_period_overlaps(row,'2026-08-01','2026-10-21') for row in records)


def test_trend_only_republication_does_not_compute_or_change_lot(tmp_path):
    generate(tmp_path)
    before=(tmp_path/'lots.xlsx').read_bytes()
    class TrendOnly(Analysis):
        get_lot_defect_rates=staticmethod(lambda *a,**k: pytest.fail('Lot must not be recomputed'))
    result=generate_yield_alert_publications(analysis=TrendOnly,publisher=results(tmp_path),
        config=SimpleNamespace(data_source=SimpleNamespace(product_code='P1')),product_dir=tmp_path,
        cache_context={'analysis_start_date':'2026-07-01','analysis_end_date':str(DAY),
            'modifier_signature':'m','warning_signature':'w','rate_override_signature':'r'},
        trend_signature='t',lot_signature='l',db_manager=None,kinds=('trend',))
    assert not result['errors']
    assert (tmp_path/'lots.xlsx').read_bytes()==before
