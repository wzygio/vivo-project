"""Real workbook + Sheet index to authenticated HTTP, without listeners or DB."""
from datetime import date, datetime
from hashlib import sha256
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient
import pandas as pd

from api.anomaly.main import create_app
from api.anomaly.settings import ApiClient
from api.yield_trace import publication
from api.yield_trace.service import TraceService
from src.shared_kernel.config import ConfigLoader
from src.yield_domain.application.alert_results import YieldAlertResults
from src.yield_domain.infrastructure.alert_result_workbooks import YieldAlertWorkbookStore


def test_published_trace_from_files_rechecks_visibility_and_source_version(tmp_path, monkeypatch):
    monkeypatch.setattr(ConfigLoader, 'get_default_decoration_flag', lambda _: False)
    index = tmp_path / 'trace.json'
    monkeypatch.setattr(publication, 'index_path', lambda _: index)
    paths = {k: tmp_path / f'{k}.xlsx' for k in ('lot', 'trend')}
    store = YieldAlertWorkbookStore(paths)
    results = YieldAlertResults(store, policy_signature=lambda _: 'policy', ttl_seconds=30,
                                lot_factory_mapping=lambda: {'G':'ARRAY'})
    day = date(2026, 1, 5)
    health = {'status':'fresh', 'refreshed_at':'2026-01-05T07:30:00'}
    args = dict(reference_date=day, coverage_start='2025-12-22', coverage_end=str(day),
                has_data=True, health=health, calculation_signature='1')
    lot = {'超规 Lot ID':'001', '异常 Code':'D', 'defect_group':'G', 'factory':'ARRAY',
           '实际不良率':'2.00%', '管控规格线':'1.00%', '不良panel数':6,
           '入库时间':'2025/12/30', '阵列投入时间':'-'}
    trend = dict(level='code', defect_group='G', defect_desc='D', period_scope='weekly',
                 time_period='2026-W01', curr_rate=.02, prev_rate=.01, rules=['上升'], lot_ids='["001"]')
    results.publish('P', 'lot', [lot], **args)
    results.publish('P', 'trend', [trend], **args)
    base = pd.DataFrame({'sheet_id':['01','02','03'], 'lot_id':['001']*3, 'total_panels':[100]*3,
                         'g_count':[5,1,0], 'g_rate':[.05,.01,0]})
    sheet = {'group_level_summary_for_chart':base, 'code_level_details':{
        'G':base.assign(defect_desc='D',defect_panel_count=base.g_count,defect_rate=base.g_rate)}}
    config = SimpleNamespace(data_source=SimpleNamespace(product_code='P',lot_ids=None))
    analysis = SimpleNamespace(get_sheet_defect_rates=lambda *a,**k: sheet)
    publication.publish_sheets(analysis,config,tmp_path,{},'test',health)
    blocked = set()
    service = TraceService(results, lambda kind, product: kind in blocked)
    caller = ApiClient('test',sha256(b'test').hexdigest(),('P',),('ARRAY',),('Yield',))
    app = create_app(service=object(),trace_service=service,clients_provider=lambda:(caller,),
                     enabled_products=lambda:['P'],clock=lambda:datetime(2026,1,5,tzinfo=ZoneInfo('Asia/Shanghai')))
    before = {p:p.read_bytes() for p in [*paths.values(), index]}
    with TestClient(app,headers={'X-API-Key':'test'}) as client:
        path = '/api/v1/yield-traces'
        response = client.get(path)
        assert response.status_code == 200
        rows = response.json()['data']
        assert {row['kind'] for row in rows} == {'lot','trend'}
        assert all(row['iso_week']=='2026-W01' and row['lots'][0]['sheet_ids']==['01'] for row in rows)
        blocked.add('lot')
        assert [r['kind'] for r in client.get(path).json()['data']] == ['trend']
        assert all(p.read_bytes()==data for p,data in before.items())
        index.write_text(index.read_text(encoding='utf-8').replace('07:30:00','07:31:00'),encoding='utf-8')
        assert client.get(path,params={'kind':'trend'}).status_code == 503
