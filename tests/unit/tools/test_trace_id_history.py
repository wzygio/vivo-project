"""ID joins use public result readers and preserve the Yield source references."""
from importlib import import_module
import json

import pandas as pd
import pytest

history = import_module('src.quality_trace_domain.application.history.id_history')
publications = import_module('src.quality_trace_domain.infrastructure.history.publications')
yield_source = import_module('skills.trace-id-history.scripts.trace_id_history')
cli = import_module('skills.trace-id-history.scripts.query')
LOT = 'L3Z66900T'


def page(*, more=False, complete=True):
    return dict(
        data=[dict(product='Z517', factory='OLED', kind='trend', iso_week='2026-W48',
                   level='group', defect_group='EL', defect_desc=None, rate=0.12,
                   lots=[dict(lot_id=LOT, sheet_ids=[LOT+'01'], selection='positive')])],
        meta=dict(status='alert', returned_count=1, period_start='2026-11-23',
                  period_end_exclusive='2026-11-30', read_at='2026-12-01', complete=complete,
                  failed_sources=[] if complete else [dict(product='M626', kind='lot')],
                  has_more=more, next_cursor='next' if more else None))


def test_paging_and_partial_response():
    calls = []

    def fetch(params):
        calls.append(params.copy())
        return page(more=len(calls) == 1, complete=False)

    result = yield_source.trace_input(fetch, {'product': 'Z517', 'limit': 1})
    assert calls[1] == {**calls[0], 'cursor': 'next'}
    assert not result['complete']
    assert len(result['traces']) == 2
    assert result['ids']['Z517']['sheet'][LOT+'01'] == [0, 1]
    assert result['ids']['Z517']['lot'][LOT] == [0, 1]


def test_looping_or_missing_cursor_is_not_a_complete_result():
    with pytest.raises(ValueError):
        yield_source.trace_input(lambda _: page(more=True), {})
    bad = page(more=True)
    bad['meta']['next_cursor'] = None
    with pytest.raises(ValueError):
        yield_source.trace_input(lambda _: bad, {})


@pytest.mark.parametrize(('kind', 'point', 'expected'), [
    ('lot', LOT, [LOT]), ('lot', LOT+'AA', [LOT+'AA', LOT]),
    ('lot', LOT+'AB', [LOT]), ('lot', LOT+'ABC', []),
    ('sheet', LOT+'01', [LOT+'01']), ('sheet', LOT+'AA', []),
    ('sheet', LOT+'011', []), ('lot', 'F'+LOT[1:]+'AA', []),
])
def test_identity(kind, point, expected):
    ids = {'lot': {LOT: [], LOT+'AA': []}, 'sheet': {LOT+'01': []}}
    assert history.matched_ids(ids, kind, point) == expected
    assert history.matched_ids({'lot': {LOT+'AA': []}}, 'lot', LOT+'AB') == []


def row(**fields):
    return dict(dict(prod_code='Z517', factory='ARRAY', step_id='18620', tt_name='TT',
                     chart_kind='sheet', point_id=LOT+'01', lot_id=LOT, tt_qty=11, usl=10,
                     start_time='2026-09-01', flag=False), **fields)


def test_readers_and_public_projection(monkeypatch):
    from src.inline_domain.infrastructure.monitor.excel_alarm_store import ExcelAlarmStore
    from src.indicator_domain.application.qtime.alert_results import QTimeAlertResults
    from types import SimpleNamespace

    def read(self, scope, product):
        if scope == 'spc':
            raise OSError('private path')
        if scope == 'aoi_rs':
            return None
        frame = pd.DataFrame([row(), row(point_id=LOT+'02', flag=True),
                              row(point_id=LOT+'03', flag='Delete'),
                              row(chart_kind='lot', point_id=LOT+'AA'),
                              row(point_id=LOT+'04', factory='TP')])
        return dict(frame=frame, refresh_meta=pd.DataFrame())

    monkeypatch.setattr(ExcelAlarmStore, 'read', read)
    monkeypatch.setattr(publications, 'hidden_row', lambda *args: False)
    alerts = pd.DataFrame([
        dict(shop=shop, prodcode=product, step_desc='A->B', f_step='A', t_step='B',
             lot_id=LOT+'AB', q_spec=2, wait_time=3, over_hours=1, timekey='20261112120000',
             flag=False)
        for shop in ('ARRAY', 'OLED') for product in ('Z517', 'M626')])
    meta = pd.DataFrame([dict(shop=shop, coverage_windows='[["2026-11-01","2026-11-30"]]',
                              decision_schema=3, candidate_count=2, product_count=2,
                              status='success', source_status='fresh') for shop in ('ARRAY', 'OLED')])
    sheets = {'__meta__': meta}
    for shop in ('ARRAY', 'OLED'):
        sheets['alerts_'+shop] = sheets['products_'+shop] = alerts[alerts.shop == shop]
    pub = QTimeAlertResults(SimpleNamespace(read=lambda: sheets), ttl_seconds=3600)
    monkeypatch.setattr(publications, 'build_qtime_alert_results', lambda **kw: pub)
    ids = {'lot': {LOT: []}, 'sheet': {LOT+'0'+str(i): [] for i in range(1, 5)}}
    result = publications.lookup('Z517', ids, ('ARRAY', 'OLED'), ('SPC', 'AOI_TT', 'AOI_RS', 'Q-Time'))
    assert len(result) == 8
    assert result['SPC-OOC']['status'] == 'unavailable'
    assert result['AOI_RS-OOS']['status'] == 'unavailable'
    assert result['AOI_TT-OOC']['status'] == 'unavailable'  # missing control limits
    tt = result['AOI_TT-OOS']['matches']
    assert {(r['entity_type'], r['entity_id']) for r in tt} == {('sheet', LOT+'01'), ('lot', LOT+'AA')}
    for shop in ('ARRAY', 'OLED'):
        hits = result['Q-Time-'+shop]['matches']
        assert len(hits) == 1
        assert hits[0]['entity_id'] == LOT+'AB' and hits[0]['matched_ids'] == [LOT]
        assert hits[0]['factory'] == shop
    assert 'flag' not in json.dumps(result) and 'private path' not in json.dumps(result)


def test_scope_and_missing_ids_do_not_read(monkeypatch):
    monkeypatch.setattr(publications, 'hidden_row', lambda *_: pytest.fail('unexpected read'))
    result = publications.lookup('Z517', {'sheet': {'X': []}, 'lot': {}}, ('OLED',), ('Q-Time',))
    assert result['Q-Time-OLED']['status'] == 'not_applicable'
    assert not any(value['matches'] for value in result.values())


@pytest.mark.parametrize(('domain', 'event', 'values', 'limits'), [
    ('SPC', 'OOS', dict(sheet_max=6, sheet_min=-9, usl=5, lsl=-8), ['usl', 'lsl']),
    ('SPC', 'OOC', dict(sheet_mean=-3, ucl=None, lcl=-2), ['lcl']),
    ('AOI_TT', 'OOC', dict(tt_qty=10, ucl=9), ['ucl']),
    ('AOI_RS', 'OOC', dict(value=3, ucl=2, lcl=0), ['ucl']),
    ('AOI_RS', 'OOS', dict(value=1.1, spec=1), ['spec']),
])
def test_crossings(domain, event, values, limits):
    assert [v['boundary'] for v in history._crossings(domain, event, values)] == limits


@pytest.mark.parametrize('value', [0, 1, None, float('inf')])
def test_inconsistent_evidence_is_not_a_hit(value):
    with pytest.raises((ValueError, TypeError)):
        history._crossings('Q-Time', 'ARRAY', dict(wait_time=value, q_spec=1))


def test_hidden_and_limited_scopes_do_not_load_workbooks(monkeypatch):
    monkeypatch.setattr(publications, 'hidden_row', lambda *_: True)
    monkeypatch.setattr(publications, '_inline', lambda *_: pytest.fail('unexpected read'))
    result = publications.lookup('Z517', {'sheet': {'X': []}, 'lot': {LOT: []}}, ('OLED',), ('SPC',))
    assert result['SPC-OOC'] == {'status': 'no_match', 'matches': []}
    assert result['AOI_TT-OOC']['status'] == 'not_applicable'


def empty_quality(payload, *, complete=True):
    return dict(
        meta=dict(product=payload['product'], products=[payload['product']], modules=['AOI_TT', 'SPC'],
                  sections=payload.get('sections', ['id_history', 'trend_history']), version='v1', contract_version='1',
                  query_id='q1', complete=complete, failed_sources=[] if complete else ['SPC-OOS'],
                  returned_count=0, has_more=False, next_cursor=None),
        summary=dict(input_count=1, event_count=0, matched_count=0, by_section={}, by_factor={}),
        matches=[], coverage=[])


def test_cli_scope_and_partial_source(monkeypatch):
    def request(self, route, payload, *, post):
        assert route == 'quality-traces/query' and post
        if payload['product'] != 'Z517':
            raise cli.QueryError('超出可查询范围')
        return empty_quality(payload, complete=False)

    monkeypatch.setattr(cli.Client, 'request', request)
    monkeypatch.setattr(cli.Client, '__init__', lambda self: None)
    with pytest.raises(cli.QueryError):
        cli.run(product='M626', lots=[LOT])
    with pytest.raises(cli.QueryError):
        cli.run(product='Z517', lots=[LOT], kind='lot')
    result = cli.run(product='Z517', lots=[LOT, LOT])
    assert not result['complete'] and list(result['ids']['Z517']['lot']) == [LOT]


def test_desktop_projection_links_multiple_traces_and_keeps_full_lot(monkeypatch):
    from src.quality_trace_domain.core.history.events import public_event, summarize

    ui = import_module('skills.trace-id-history.scripts.debug_ui')
    data = yield_source.trace_input(lambda params: page(more='cursor' not in params), {})
    frame = pd.DataFrame([row(chart_kind='lot', point_id=LOT+'AA')])
    matches = history._matches(frame, 'AOI_TT', 'OOS', data['ids']['Z517'], ('ARRAY',))
    events = [public_event('Z517', 'id_history', 'AOI_TT-OOS', m) for m in matches]
    coverage = [dict(product='Z517', section='id_history', factor='AOI_TT-OOS', status='hit')]

    def request(self, route, payload, *, post=False):
        if route == 'yield-traces':
            return page(more='cursor' not in payload)
        result = empty_quality(payload)
        result['meta']['returned_count'] = len(events)
        result.update(matches=events, coverage=coverage, summary=summarize(events, coverage, ['id_history'], 2))
        return result

    monkeypatch.setattr(cli.Client, 'request', request)
    monkeypatch.setattr(cli.Client, '__init__', lambda self: None)
    tables = ui.tables(cli.run(from_yield=True))
    assert len(tables['超规明细']) == 1
    record = dict(zip(ui.COLUMNS['超规明细'], tables['超规明细'][0]))
    assert record['完整 ID'] == LOT+'AA' and record['入库序号'] == '1, 2'
    assert record['超规依据'] == '11 > USL 10'
    assert tables['关联 ID'][0][3] == 'AOI_TT-OOS'
    assert 'flag' not in json.dumps(tables)


@pytest.mark.parametrize('kind', ['lot', 'sheet'])
def test_cli_single_id_type(kind, monkeypatch, capsys):
    monkeypatch.setattr(cli.Client, '__init__', lambda self: None)
    monkeypatch.setattr(cli.Client, 'request', lambda self, route, data, **kwargs: empty_quality(data))
    monkeypatch.setattr('sys.argv', ['query.py', '--product', 'Z517', f'--{kind}-id', 'ID1', '--format', 'json'])
    assert cli.main() == 0
    assert json.loads(capsys.readouterr().out)['ids']['Z517'][kind] == {'ID1': []}
