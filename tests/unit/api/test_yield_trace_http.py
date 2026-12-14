from datetime import datetime
from hashlib import sha256
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient
import pandas as pd
import pytest

from api.anomaly.main import create_app
from api.anomaly.settings import ApiClient
from api.yield_trace.service import TraceService

PATH = '/api/v1/yield-traces'
HEADERS = {'X-API-Key': 'fixture'}
NOW = datetime(2026, 12, 14, 10, tzinfo=ZoneInfo('Asia/Shanghai'))


@pytest.fixture
def source():
    lot = {'超规 Lot ID': '001', '异常 Code': 'D', 'factory': 'ARRAY', 'defect_group': 'G',
           '实际不良率': '1.50%', '管控规格线': '1.00%', '入库时间': '2026/12/08', 'flag': False}
    trend = {'time_period':'2026-W50', 'level':'group', 'defect_group':'G', 'defect_desc':None,
             'curr_rate':.02, 'prev_rate':.01, 'rules':'["上升"]', 'lot_ids':'["001","002"]', 'flag':False}
    return {'lot':[lot, dict(lot, factory='TP', **{'超规 Lot ID':'secret'})], 'trend':[trend]}


@pytest.fixture
def client(source):
    def read(product, kind, reference, **kwargs):
        assert kwargs['check_freshness'] is False
        return SimpleNamespace(status='ready', release_evidence=True, metadata={'release_schema_version': 1 if kind == 'lot' else 2},
                               release_records=pd.DataFrame(source[kind]))
    results = SimpleNamespace(read=read, store=SimpleNamespace(is_product_absent=lambda *args:False),
                              lot_factory_mapping=lambda:{'G':'ARRAY'}, lot_ids_for_product=lambda _: None)
    index = {'001':{'G':{'D':{'selection':'concentrated','sheet_ids':['01']},
                         '':{'selection':'positive','sheet_ids':['02']}}}, '002':{}}
    service = TraceService(results, lambda *args:False, lambda *args:index)
    principal = ApiClient('test', sha256(b'fixture').hexdigest(), ('P',), ('ARRAY',), ('Yield',))
    app = create_app(service=object(), trace_service=service, clock=lambda:NOW,
                     clients_provider=lambda:(principal,), enabled_products=lambda:['P','Q'])
    with TestClient(app) as c:
        yield c


def test_default_and_filters(client):
    response = client.get(PATH, headers=HEADERS)
    assert response.status_code == 200
    assert 'secret' not in response.text and 'flag' not in response.text
    body = response.json()
    assert body['meta']['period_start'].startswith('2026-12-07')
    assert body['meta']['period_end_exclusive'].startswith('2026-12-14')
    assert body['meta']['returned_count'] == 2 and body['meta']['complete']
    lot = client.get(PATH, params={'kind':'lot','sheet_id':'01'}, headers=HEADERS).json()['data'][0]
    assert lot['lots'] == [{'lot_id':'001','sheet_ids':['01'],'selection':'concentrated'}]
    trend = client.get(PATH, params={'kind':'trend','lot_id':'002'}, headers=HEADERS).json()['data'][0]
    assert trend['lots'] == [{'lot_id':'002','sheet_ids':[],'selection':'none'}]


def test_round_dates_paginate_and_recheck_current_result(client, source):
    params = {'start_date':'2026-12-02','end_date':'2026-12-10','limit':1,'product':' '}
    page = client.get(PATH, params=params, headers=HEADERS).json()
    assert page['meta']['period_start'].startswith('2026-11-30')
    assert page['meta']['period_end_exclusive'].startswith('2026-12-14')
    params['cursor'] = page['meta']['next_cursor']
    assert params['cursor']
    assert not client.get(PATH,params=params,headers=HEADERS).json()['meta']['has_more']
    source['lot'].clear()
    assert client.get(PATH,params=params,headers=HEADERS).status_code == 410


def test_auth_and_invalid_scope(client):
    assert client.get(PATH).status_code == 401
    for params in [{'product':'Q'}, {'factory':'TP'}]:
        assert client.get(PATH,params=params,headers=HEADERS).status_code == 403
    for params in [{'foo':'x'}, {'start_date':'2026-12-14'}, {'limit':0}, {'cursor':'bad'}]:
        assert client.get(PATH,params=params,headers=HEADERS).status_code == 422


def test_bad_membership_never_silently_drops_sources(client,source):
    source['trend'][0]['lot_ids'] = 'broken'
    partial = client.get(PATH, headers=HEADERS).json()
    assert not partial['meta']['complete'] and partial['meta']['returned_count'] == 1
    response = client.get(PATH,params={'kind':'trend'},headers=HEADERS)
    assert response.status_code == 503 and 'broken' not in response.text
    assert response.json()['error']['failed_sources'][0]['kind'] == 'trend'


def test_missing_roster_and_hidden_lots_do_not_become_empty_success(client, source):
    source['lot'][0]['flag'] = True
    source['trend'][0]['lot_ids'] = '["unpublished"]'
    result = client.get(PATH, headers=HEADERS).json()
    assert not result['data'] and not result['meta']['complete']
    assert result['meta']['failed_sources'][0]['kind'] == 'trend'


def test_non_yield_client_never_reaches_the_reader():
    caller = ApiClient('spc', sha256(b'fixture').hexdigest(), ('P',), ('ARRAY',), ('SPC',))
    app = create_app(service=object(), trace_service=object(), enabled_products=lambda: ['P'],
                     clients_provider=lambda: (caller,))
    with TestClient(app) as client:
        assert client.get(PATH, headers=HEADERS).status_code == 403
