import json

import pandas as pd
import pytest

from src.yield_domain.core.sheet_lot.trace import weekly_lots, select_sheets, encode_lots
from src.yield_domain.application.alert_service import AlertService


def test_membership_uses_iso_year_and_all_distinct_receipts():
    panel = pd.DataFrame({'lot_id': ['002', '001', '001', '001'],
                          'warehousing_time': ['20241230', '20250101', '20250105', '20250106']})
    assert weekly_lots(panel) == {'2025-W01': ['001', '002'], '2025-W02': ['001']}
    assert json.loads(encode_lots(['002', '001', '001'])) == ['001', '002']
    with pytest.raises(ValueError):
        encode_lots([''])


def test_trend_history_carries_weekly_ids_with_no_change_to_detector():
    frame = pd.DataFrame({'time_period': ['2025-W01', '2025-W02'],
                          'total_panels': [2000, 2000],
                          'defect_rate': [.001, .01], 'defect_group': ['A', 'A']})
    result = AlertService.get_dashboard_alert_history({'weekly': frame}, {}, load_lots=lambda: {'2025-W02': ['001']})
    assert json.loads(result[0]['lot_ids']) == ['001']


@pytest.mark.parametrize('counts,expected,method', [
    ([9, 8, 1, 1, 0, 0], ['0', '1'], 'concentrated'),
    ([2, 1, 0, 0, 0, 0], ['0', '1'], 'positive'),
    ([0, 0], [], 'none'),
    ([5, 5, 5], ['0','1','2'], 'positive'),
])
def test_sheet_selection(counts, expected, method):
    rows = [(str(i), 100, count, count / 100) for i, count in enumerate(counts)]
    assert select_sheets(rows) == (expected, method)


def test_weighted_rate_not_just_count_and_positive_rate_survives_rounding():
    assert select_sheets([('A', 1000, 9, .009), ('B', 100, 4, .04)]) == (['B'], 'concentrated')
    assert select_sheets([('C', 50, 0, .001)]) == (['C'], 'positive')


def test_backfill_only_matching_weeks_keeps_decisions_and_leading_zeros():
    from api.yield_trace.backfill import add_memberships
    before = pd.DataFrame({'time_period': ['2026-W46', '2026-W47', '2026-W48'],
                           'period_scope': ['weekly'] * 3, 'flag': [True, False, 'Delete'],
                           'lot_ids': ['["old"]', None, None]})
    updated, count = add_memberships(before, {'2026-W47', '2026-W48'}, {'2026-W47': ['001']})
    assert count == 2
    assert updated.lot_ids.tolist() == ['["old"]', '["001"]', '[]']
    pd.testing.assert_frame_equal(updated.drop(columns='lot_ids'), before.drop(columns='lot_ids'))
    assert before.lot_ids.iloc[1] is None


def test_published_selection_uses_full_roster_and_distinguishes_group_and_code():
    from src.yield_domain.application.sheet_lot.trace_index import build_trace_index
    base = pd.DataFrame({'lot_id': ['L'] * 3, 'sheet_id': ['S1','S2','S3'], 'total_panels': [100]*3,
                         'g_count': [5,5,1], 'g_rate': [.05,.05,.01]})
    detail = base.iloc[:2].assign(defect_desc='D', defect_panel_count=[5,1],defect_rate=[.05,.01])
    result = build_trace_index({'group_level_summary_for_chart': base, 'code_level_details': {'G':detail}})
    assert result['L']['G']['D'] == {'sheet_ids':['S1'], 'selection':'concentrated'}
    assert result['L']['G']['']['sheet_ids'] == ['S1','S2','S3']


def test_offline_maintenance_refuses_missing_snapshot_without_database(tmp_path, monkeypatch):
    from src.yield_domain.infrastructure.repositories import yield_repository as repo
    from src.yield_domain.application.dtos import YieldDataPolicy, YieldQueryConfig
    monkeypatch.setattr(repo, 'DatabaseManager', lambda: pytest.fail('unexpected database'))
    with repo.snapshot_only():
        source = repo.PanelRepository(tmp_path / 'absent.parquet', YieldDataPolicy())
        with pytest.raises(repo.YieldSourceReadError):
            source.get_panel_details(YieldQueryConfig(
                product_code='P', start_date='2026-11-16', end_date='2026-12-13'))
