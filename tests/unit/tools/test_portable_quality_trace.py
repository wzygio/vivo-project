"""Run the exported Skill in an isolated interpreter with no site packages."""
from contextlib import contextmanager
from hashlib import sha256
from html import unescape
import re
from http.server import BaseHTTPRequestHandler, HTTPServer
from importlib import import_module
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import parse_qs, urlsplit

import pytest

SKILL = Path(__file__).resolve().parents[3] / 'skills' / 'trace-id-history'
LOT = '012345678'
SHEET = LOT + '01'


@pytest.fixture
def skill_config(tmp_path, monkeypatch):
    client = import_module('skills.trace-id-history.scripts.trace_client')
    path = tmp_path / 'portable' / '.env'
    path.parent.mkdir()
    monkeypatch.setattr(client, 'ENV_FILE', path)
    return path


def test_local_file_is_independent(skill_config, monkeypatch):
    client = import_module('skills.trace-id-history.scripts.trace_client')
    monkeypatch.setenv('VIVO_TRACE_API_URL', 'https://other.invalid')
    monkeypatch.setenv('API_KEY', 'unrelated')
    skill_config.write_text('API_KEY = "example#1=2" # fixture\n', encoding='utf-8-sig')
    caller = client.Client()
    assert caller._root == 'http://10.72.26.31:8890'
    assert caller._key == 'example#1=2'
    assert os.getenv('API_KEY') == 'unrelated'
    skill_config.write_text('API_URL=https://example.invalid/\nAPI_KEY=new#key\n', encoding='utf8')
    assert client._access() == ('https://example.invalid', 'new#key')


@pytest.mark.parametrize('body', [None, 'API_KEY=', 'API_KEY=one\nAPI_KEY=two', 'API_KEY="unclosed'])
def test_missing_or_invalid_key_never_uses_ambient_credentials(skill_config, monkeypatch, body):
    client = import_module('skills.trace-id-history.scripts.trace_client')
    monkeypatch.setenv('VIVO_TRACE_API_KEY', 'ambient')
    monkeypatch.setenv('API_KEY', 'ambient')
    monkeypatch.chdir(skill_config.parent.parent)
    Path('.env').write_text('API_KEY=wrong-file', encoding='utf8')
    if body is not None:
        skill_config.write_text(body, encoding='utf8')
    with pytest.raises(client.QueryError, match=r'\.env') as exc:
        client.Client()
    assert 'unclosed' not in str(exc.value)


@contextmanager
def api(responder):
    """In-process loopback fixture, no service child or existing listeners."""
    key = secrets.token_hex()
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            route = urlsplit(self.path)
            payload = (json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                       if self.command == 'POST' else dict(parse_qs(route.query)))
            calls.append((self.command, route.path, payload))
            if not secrets.compare_digest(self.headers.get('X-API-Key', ''), key):
                code, page = 401, {}
            else:
                code, page = responder(route.path, payload)
            self.send_response(code)
            if code == 307:
                self.send_header('Location', '/other')
            self.end_headers()
            self.wfile.write(json.dumps(page).encode())

        do_POST = do_GET

    with HTTPServer(('127.0.0.1', 0), Handler) as server:
        address = server.server_address
        thread = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield (f'http://127.0.0.1:{address[1]}', key, calls)
        finally:
            server.shutdown()
            thread.join(timeout=5)
            assert not thread.is_alive()
            server.server_close()
            with socket.socket() as check:
                check.settimeout(1)
                assert check.connect_ex(address) != 0


def standalone(tmp_path, responder, *args):
    with TemporaryDirectory(dir=tmp_path) as work, api(responder) as (url, key, calls):
        isolated = Path(work) / 'portable'
        shutil.copytree(SKILL, isolated, ignore=shutil.ignore_patterns('__pycache__', '.env'))
        env = {k: os.environ[k] for k in ('SYSTEMROOT', 'WINDIR', 'TEMP', 'TMP') if k in os.environ}
        (isolated / '.env').write_text(f'API_URL={url}\nAPI_KEY={key}\n', encoding='utf-8')
        proc = subprocess.run(
            [sys.executable, '-I', '-S', '-B', '-X', 'utf8', str(isolated / 'scripts' / 'query.py'), *args],
            cwd=tmp_path, capture_output=True, timeout=20, env=env, encoding='utf-8')
        assert key not in proc.stdout + proc.stderr
    assert not proc.stderr
    return proc.returncode, proc.stdout, calls


def source_page(cursor=False, *, complete=True, empty=False):
    row = dict(product='Z517', factory='ARRAY', kind='lot', iso_week='2026-W49',
               level='code', defect_group='EL', defect_desc='B' if cursor else 'A',
               rate=.12, lots=[dict(lot_id=LOT, sheet_ids=[SHEET], selection='positive')])
    more = not cursor and not empty
    return dict(data=[] if empty else [row],
                meta=dict(complete=complete, status='ok' if empty else 'alert',
                          failed_sources=[] if complete else [dict(product='M626', kind='lot')],
                          returned_count=0 if empty else 1, period_start='2026-11-30',
                          period_end_exclusive='2026-12-07', read_at='2026-12-10',
                          has_more=more, next_cursor='src2' if more else None))


@pytest.mark.parametrize('args', [(), ('--product', 'Z517'), ('--module', 'AOI_TT'),
                                  ('--product', 'Z517', '--from-yield', '--lot-id', LOT)])
def test_no_implicit_yield_or_mixed_request(tmp_path, args):
    code, _, calls = standalone(tmp_path, lambda *_: (500, {}), *args)
    assert code == 1
    assert calls == []


def test_empty_yield_does_not_query_all(tmp_path):
    code, output, calls = standalone(tmp_path, lambda *_: (200, source_page(empty=True)), '--from-yield')
    assert code == 0
    assert '未查到符合筛选条件的已公开有效入库预警' in output
    assert '工作簿' in output and '已授权产品' in output
    assert '未执行追溯查询' in output and '<h2>判读说明</h2>' in output
    assert len(calls) == 1 and calls[0][:2] == ('GET', '/api/v1/yield-traces')


@pytest.mark.parametrize('complete', [True, False])
def test_empty_yield_distinguishes_public_scope_from_missing_sources(tmp_path, complete):
    page = source_page(empty=True, complete=complete)
    page['meta']['period_end_exclusive'] = '2026-12-14'
    code, output, calls = standalone(tmp_path, lambda *_: (200, page), '--from-yield',
                                     '--product', 'Z576', '--kind', 'trend', '--factory', 'ARRAY',
                                     '--start-date', '2026-12-02', '--end-date', '2026-12-16')
    assert code == (0 if complete else 2) and len(calls) == 1
    assert 'Z576' in output and '周趋势超规' in output and 'ARRAY' in output
    assert '2026-11-30 至 2026-12-14（不含结束时刻）' in output
    assert '2026-12-02' in output and '2026-12-16' in output
    assert ('未查到符合筛选条件的已公开有效入库预警' in output) == complete
    assert ('入库取号存在缺口' in output) != complete
    assert '未执行追溯查询' in output


@pytest.mark.parametrize('status', [307, 403, 410, 503])
def test_yield_failure_does_not_leak_or_follow_redirect(tmp_path, status):
    code, output, calls = standalone(tmp_path, lambda *_: (status, {'detail': 'private'}),
                                    '--product', 'Z517', '--kind', 'lot')
    assert code == 1
    assert str(status) in output and 'private' not in output
    assert len(calls) == 1 and calls[0][:2] == ('GET', '/api/v1/yield-traces')


def test_yield_loop_fails_closed(tmp_path):
    code, _, calls = standalone(tmp_path, lambda *_: (200, source_page()), '--from-yield', '--limit', '1')
    assert code == 1
    assert [x[0] for x in calls] == ['GET', 'GET']


def quality_page(request, *, more=False, version='r1', complete=True):
    sections = request.get('sections', ['id_history', 'trend_history'])
    section = sections[-1] if request.get('cursor') or not more else sections[0]
    count = 2 if 'cursor' in request or more else 1
    kind = 'sheet' if request.get('sheet_ids') else 'lot'
    key = request[f'{kind}_ids'][0]
    product = request.get('product')
    products = [product] if product else ['Z517', 'M626']
    factors = {'id_history': 'AOI_TT-OOS', 'trend_history': 'AOI_TT-TREND'}
    event = dict(product=products[0], section=section, factor=factors[section], event_id='e2' if request.get('cursor') else 'e1',
                 source='replay' if section == 'trend_history' else 'official',
                 matched_inputs=[dict(type=kind, id=key)], entity_type=kind,
                 entity_id=key if kind == 'sheet' else key + 'AA', factory='ARRAY',
                 step_id='T1', parameter='粒子', occurred_at='2026-12-01', period='', glass_ids=[],
                 evidence=[dict(measure='tt_qty', value=11, boundary='usl', limit=10)])
    tally = dict(event_count=1, matched_count=1, official=1, replay=0, clue=0)
    return dict(
        meta=dict(product=product, products=products, modules=request.get('modules', ['AOI_TT', 'SPC']),
                  sections=sections, version=version, contract_version='1', query_id='q1',
                  complete=complete, failed_sources=[] if complete else ['SPC-OOS'],
                  returned_count=1, has_more=more, next_cursor='hits2' if more else None),
        summary=dict(input_count=len(request.get('sheet_ids', [])) + len(request.get('lot_ids', [])),
                     event_count=count, matched_count=1,
                     by_section={s: dict(tally, official=int(s == 'id_history'), replay=int(s == 'trend_history'))
                                 for s in sections}, by_factor={factors[s]: tally for s in sections}),
        coverage=[dict(product=p, section=s, factor=factors[s], status='hit' if p == products[0] else 'no_match',
                       reason='', windows=[]) for p in products for s in sections],
        matches=[event])


def test_standalone_only_direct_ids(tmp_path):
    code, output, calls = standalone(
        tmp_path, lambda _, payload: (200, quality_page(payload)), '--product', 'Z517', '--lot-id', LOT,
        '--lot-id', LOT, '--format', 'json')
    assert code == 0
    assert len(calls) == 1 and calls[0][:2] == ('POST', '/api/v1/quality-traces/query')
    assert calls[0][2] == {'product': 'Z517', 'lot_ids': [LOT]}
    result = json.loads(output)
    assert result['complete']
    assert result['queries'][0]['meta']['sections'] == ['id_history', 'trend_history']
    assert result['queries'][0]['matches'][0]['entity_id'] == LOT + 'AA'


def test_standalone_module_selection_without_known_product(tmp_path):
    code, report, calls = standalone(
        tmp_path, lambda _, payload: (200, quality_page(payload)), '--sheet-id', SHEET,
        '--section', 'trend_history', '--module', 'AOI_TT', '--module', 'SPC', '--module', 'AOI_TT')
    assert code == 0
    assert calls == [('POST', '/api/v1/quality-traces/query',
                      {'sheet_ids': [SHEET], 'sections': ['trend_history'], 'modules': ['AOI_TT', 'SPC']})]
    assert 'Z517、M626' in report and 'AOI_TT、SPC' in report and 'ID 超规' not in report
    assert '<td>M626</td><td>趋势与批次关联</td><td>AOI_TT-TREND</td>' in report and '已覆盖未命中' in report
    assert '事件 e1' in report and '<strong>Z517</strong>' in report


def test_programmatic_modules_do_not_leak_to_yield():
    cli = import_module('skills.trace-id-history.scripts.query')
    calls = []

    class Fake:
        def request(self, route, payload, *, post=False):
            calls.append(payload)
            return quality_page(payload) if post else source_page(cursor=True)

    cli.run(client=Fake(), from_yield=True, modules=['AOI_TT'], section='id_history')
    assert calls == [{}, {'product': 'Z517', 'sections': ['id_history'], 'modules': ['AOI_TT'],
                          'lot_ids': [LOT], 'sheet_ids': [SHEET]}]


@pytest.mark.parametrize('modules', ['AOI_TT', ['foo'], ['AOI_TT', '']])
def test_invalid_modules_fail_before_yield(modules):
    cli = import_module('skills.trace-id-history.scripts.query')
    with pytest.raises(cli.QueryError, match='模块'):
        cli.run(client=object(), from_yield=True, modules=modules)


def test_standalone_direct_html_without_yield(tmp_path):
    target = tmp_path / 'report.html'
    code, output, calls = standalone(
        tmp_path, lambda _, payload: (200, quality_page(payload)),
        '--product', 'Z517', '--lot-id', LOT, '--report-file', str(target))
    assert code == 0
    assert output == target.read_text(encoding='utf-8')
    assert output.startswith('<!doctype html>') and LOT + 'AA' in output and '11 &gt; USL 10' in output
    assert '入库' not in output and len(calls) == 1


@pytest.mark.parametrize('complete', [True, False])
def test_canonical_report_matches_json_renderer_and_desktop(tmp_path, monkeypatch, complete):
    cli = import_module('skills.trace-id-history.scripts.query')
    ui = import_module('skills.trace-id-history.scripts.debug_ui')
    target = tmp_path / '报告' / '追溯.html'
    code, output, calls = standalone(
        tmp_path, lambda _, body: (200, quality_page(body, complete=complete)),
        '--product', 'Z517', '--sheet-id', SHEET, '--section', 'trend_history',
        '--report-file', str(target), '--format', 'json')
    assert code == (0 if complete else 2) and len(calls) == 1
    result = json.loads(output)
    report = cli.html_report(result)
    assert target.read_bytes() == report.encode('utf-8')
    assert re.findall(r'<h2>(.*?)</h2>', report) == ['查询摘要', 'Z517 · 第 1 批', '判读说明']
    assert '<html lang="zh-CN">' in report and '@media print' in report
    assert '<td>1</td><td>Z517</td><td>1</td><td>1</td><td>1</td><td>0</td><td>1</td><td>0</td>' in report
    assert ('部分结果' in report) == (not complete)
    assert '查询标识 q1' in report and '数据版本 r1' in report
    desktop = tmp_path / 'desktop.html'
    monkeypatch.setattr(ui.filedialog, 'asksaveasfilename', lambda **kwargs: str(desktop))
    from types import SimpleNamespace
    ui.Window.export(SimpleNamespace(root=None, result=result), report=True)
    assert target.read_bytes() == desktop.read_bytes()


def test_report_file_is_not_replaced_or_created_for_failed_query(tmp_path):
    target = tmp_path / 'existing.html'
    target.write_text('existing', encoding='utf-8')
    args = ('--lot-id', LOT, '--report-file', str(target))
    code, output, _ = standalone(tmp_path, lambda _, body: (200, quality_page(body)), *args)
    assert code == 1 and '已存在' in output and target.read_text('utf-8') == 'existing'
    target.unlink()
    code, output, _ = standalone(tmp_path, lambda *_: (503, {}), *args)
    assert code == 1 and not target.exists() and '不良追溯报告' not in output


def test_report_filename_must_be_html_before_request(tmp_path):
    target = tmp_path / 'report.md'
    code, output, calls = standalone(tmp_path, lambda *_: (503, {}),
                                     '--lot-id', LOT, '--report-file', str(target))
    assert code == 1 and '.html' in output and not calls and not target.exists()


def test_html_is_self_contained_and_api_fields_are_text():
    cli = import_module('skills.trace-id-history.scripts.query')
    page = quality_page(dict(product='Z517', sheet_ids=[SHEET], sections=['trend_history']))
    unsafe = '<img src="https://example.invalid/"><script>alert(1)</script>'
    page['matches'][0]['parameter'] = unsafe
    page['meta']['query_id'] = unsafe
    report = cli.html_report(dict(complete=True, queries=[page], queried_at='2026-12-10'))
    assert report.count('&lt;img') == 2
    assert '<script' not in report and '<img' not in report and '<link' not in report
    assert 'Content-Security-Policy' in report and "default-src 'none'" in report
    assert report.endswith('</html>\n')


def test_report_keeps_clues_out_of_matched_ids_and_marks_limitations():
    cli = import_module('skills.trace-id-history.scripts.query')
    page = quality_page(dict(product='Z517', sheet_ids=[SHEET], sections=['trend_history']), complete=False)
    page['matches'][0].update(source='clue', factor='IQC-MATERIAL')
    page['meta']['modules'] = ['IQC_MATERIAL']
    page['meta']['failed_sources'] = ['IQC-MATERIAL']
    page['coverage'][0].update(status='partial', reason='material_unverified', factor='IQC-MATERIAL')
    page['summary']['matched_count'] = 0
    page['summary']['by_section']['trend_history'].update(matched_count=0, replay=0, clue=1)
    report = cli.html_report(dict(complete=False, queries=[page], queried_at='2026-12-10'))
    assert '<td>1</td><td>Z517</td><td>1</td><td>0</td><td>1</td><td>0</td><td>0</td><td>1</td><td>部分结果、部分覆盖 1</td>' in report
    assert '<h4>待核实线索</h4>' in report and '材料实耗批次未核实' in report


def test_standalone_yield_then_trace(tmp_path):
    def reply(path, data):
        if path == '/api/v1/yield-traces':
            return 200, source_page('cursor' in data, complete=False)
        return 200, quality_page(data, more='cursor' not in data)
    code, output, calls = standalone(
        tmp_path, reply, '--from-yield', '--kind', 'lot', '--factory', 'ARRAY', '--section', 'both',
        '--start-date', '2026-11-30', '--limit', '1')
    assert code == 2
    assert [x[0] for x in calls] == ['GET', 'GET', 'POST', 'POST']
    assert calls[1][2]['cursor'] == ['src2'] and calls[3][2]['cursor'] == 'hits2'
    posted = calls[2][2]
    assert set(posted) <= {'product', 'sections', 'limit', 'lot_ids', 'sheet_ids'}
    assert posted['lot_ids'] == [LOT] and posted['sheet_ids'] == [SHEET]
    assert '1, 2' in output and '回算' in output and '部分' in output and 'M626' in output
    assert 'e1' in output and 'e2' in output


def test_quality_version_change_discards_result(tmp_path):
    def reply(_, data):
        return (200, quality_page(data, version='r2' if 'cursor' in data else 'r1', more='cursor' not in data))
    code, output, calls = standalone(tmp_path, reply, '--product', 'Z517', '--lot-id', LOT)
    assert code == 1
    assert len(calls) == 2 and LOT not in output



def test_standalone_real_api_routes(tmp_path):
    """Exercise the shipped routes, not just a mock of their response shape."""
    from types import SimpleNamespace

    from fastapi.testclient import TestClient

    from api.anomaly.main import create_app
    from api.anomaly.settings import ApiClient

    key = secrets.token_hex()
    principal = ApiClient('portable', sha256(key.encode()).hexdigest(), ('Z517',), ('ARRAY',),
                          ('Yield', 'AOI_TT'))

    def read(*_):
        return [source_page(i)['data'][0] for i in (False, True)], []

    def quality(product, ids, sections, factories, domains, day):
        assert product == 'Z517' and ids == {'sheet': (SHEET,), 'lot': (LOT,)}
        initial = quality_page(dict(product=product, sheet_ids=[SHEET], sections=sections))
        template = initial['matches'][0]
        return dict(matches=[dict(template, event_id=f'e{i}') for i in range(201)],
                    coverage=initial['coverage'])

    app = create_app(service=object(), trace_service=SimpleNamespace(read=read), quality_service=quality,
                     enabled_products=lambda: ['Z517'], clients_provider=lambda: (principal,))
    with TestClient(app, headers={'X-API-Key': key}) as client:
        def reply(path, data):
            if path == '/api/v1/yield-traces':
                resp = client.get(path, params=data)
            else:
                resp = client.post(path, json=data)
            return resp.status_code, resp.json()

        code, output, calls = standalone(tmp_path, reply, '--from-yield', '--limit', '1', '--format', 'json')
    assert code == 0
    assert [c[0] for c in calls] == ['GET', 'GET', 'POST', 'POST']
    result = json.loads(output)
    assert result['yield_complete'] and result['complete']
    assert result['queries'][0]['meta']['returned_count'] == 201
    assert result['queries'][0]['matches'][-1]['source_refs'] == [0, 1]


@pytest.mark.parametrize(('module', 'section', 'factor', 'kind', 'value'), [
    ('Q-Time', 'id_history', 'Q-Time-OLED', 'lot', LOT),
    ('IQC_LIFETIME', 'trend_history', 'IQC-LIFETIME', 'sheet', SHEET),
    ('IQC_MATERIAL', 'trend_history', 'IQC-MATERIAL', 'sheet', SHEET),
])
def test_module_only_real_api_auto_section_and_products(tmp_path, module, section, factor, kind, value):
    from fastapi.testclient import TestClient

    from api.anomaly.main import create_app
    from api.anomaly.settings import ApiClient

    key = secrets.token_hex()
    principal = ApiClient('portable', sha256(key.encode()).hexdigest(), ('Z517', 'M626'), ('OLED',),
                          ('SPC',))
    queries = []

    def quality(product, ids, sections, factories, domains, day):
        queries.append((product, sections, domains))
        return dict(matches=[], coverage=[dict(section=section, factor=factor, status='no_match')])

    app = create_app(service=object(), quality_service=quality,
                     enabled_products=lambda: ['Z517', 'M626', 'OTHER'], clients_provider=lambda: (principal,))
    with TestClient(app, headers={'X-API-Key': key}) as client:
        def reply(path, data):
            response = client.post(path, json=data)
            return response.status_code, response.json()

        code, output, calls = standalone(tmp_path, reply, '--module', module, f'--{kind}-id', value, '--format', 'json')
    assert code == 0
    assert calls == [('POST', '/api/v1/quality-traces/query', {'modules': [module], kind + '_ids': [value]})]
    assert sorted(queries) == [(p, (section,), (module,)) for p in ('M626', 'OTHER', 'Z517')]
    query = json.loads(output)['queries'][0]
    assert query['meta']['modules'] == [module] and query['meta']['sections'] == [section]
    assert query['meta']['product'] is None and sorted(query['meta']['products']) == ['M626', 'OTHER', 'Z517']
    assert sorted(row['product'] for row in query['coverage']) == ['M626', 'OTHER', 'Z517']


def test_multiple_batches_and_products_keep_separate_summaries():
    cli = import_module('skills.trace-id-history.scripts.query')
    calls = []

    class Fake:
        def request(self, route, payload, *, post=False):
            if not post:
                return source_page(cursor=True)
            calls.append(payload)
            return quality_page(payload)
    result = cli.run(client=Fake(), product='Z517', sheets=[f'{i:011d}' for i in range(1001)])
    assert len(result['queries']) == 2
    assert [len(c['sheet_ids']) for c in calls] == [1000, 1]
    summary = cli.html_report(result).split('<h2>Z517 · 第 1 批</h2>')[0]
    assert '请勿直接累加' in summary
    assert '<td>1</td><td>Z517</td><td>1000</td>' in summary and '<td>2</td><td>Z517</td><td>1</td>' in summary
    assert '合计' not in summary


def test_yield_products_not_combined_and_lot_without_sheet():
    cli = import_module('skills.trace-id-history.scripts.query')
    calls = []

    class Fake:
        def request(self, route, payload, *, post=False):
            if not post:
                page = source_page(cursor=True)
                page['data'].append(dict(page['data'][0], product='M626',
                                         lots=[dict(lot_id=LOT, selection='none', sheet_ids=[])]))
                page['meta']['returned_count'] = 2
                return page
            calls.append(payload)
            return quality_page(payload)
    result = cli.run(client=Fake(), from_yield=True)
    assert len(result['queries']) == 2
    assert [c['product'] for c in calls] == ['Z517', 'M626']
    assert 'sheet_ids' not in calls[1]
    assert [query['matches'][0]['source_refs'] for query in result['queries']] == [[0], [1]]



@pytest.mark.parametrize('issue', ['wrong_id', 'count', 'version', 'source', 'product', 'modules', 'coverage'])
def test_invalid_trace_rejected(issue):
    cli = import_module('skills.trace-id-history.scripts.query')

    class Fake:
        def request(self, route, payload, *, post=False):
            page = quality_page(payload)
            if issue == 'wrong_id':
                page['matches'][0]['matched_inputs'][0]['id'] = 'other'
            elif issue == 'count':
                page['summary']['event_count'] += 1
            elif issue == 'version':
                page['meta']['contract_version'] = '0'
            elif issue == 'product':
                page['matches'][0]['product'] = 'M626'
            elif issue == 'modules':
                page['meta']['modules'] = ['SPC']
            elif issue == 'coverage':
                page['coverage'][0]['product'] = 'M626'
            else:
                page['matches'][0]['source'] = 'unknown'
            return page
    with pytest.raises(cli.QueryError):
        cli.run(client=Fake(), product='Z517', lots=[LOT], modules=['AOI_TT'])


def test_direct_query_without_any_yield_module(monkeypatch):
    cli = import_module('skills.trace-id-history.scripts.query')
    monkeypatch.setitem(sys.modules, 'skills.trace-id-history.scripts.trace_id_history', None)

    class Fake:
        def request(self, route, payload, *, post=False):
            assert post and route == 'quality-traces/query'
            page = quality_page(payload, complete=False)
            page['coverage'].append(dict(product='Z517', section='trend_history', factor='SPC-CPK', status='partial',
                                         windows=[], gaps=['2026-W48']))
            return page
    result = cli.run(client=Fake(), product='Z517', sheets=[SHEET], section='trend_history')
    report = cli.html_report(result)
    assert '2026-W48' in report and '部分' in report and '入库' not in report
    assert not result['complete']


@pytest.mark.parametrize('url', ['file:///tmp/no', 'https://u:p@example.com', 'http://', 'http://example.com?token=x'])
def test_endpoint_must_be_clean_and_explicit(skill_config, url):
    cli = import_module('skills.trace-id-history.scripts.query')
    skill_config.write_text(f'API_URL={url}\nAPI_KEY=fixture', encoding='utf8')
    with pytest.raises(cli.QueryError, match='API_URL'):
        cli.Client()


def test_desktop_manual_and_yield():
    """Exercise Tk widgets without displaying an interactive window."""
    from time import monotonic

    tk = pytest.importorskip('tkinter')
    ui = import_module('skills.trace-id-history.scripts.debug_ui')
    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip('Tk needs a desktop session')
    root.withdraw()
    cli = import_module('skills.trace-id-history.scripts.query')
    calls = []

    class Fake:
        def request(self, route, payload, *, post=False):
            calls.append(route)
            if not post:
                return source_page(cursor=True)
            return quality_page(payload)

    window = ui.Window(root, query=lambda **kwargs: cli.run(client=Fake(), **kwargs))
    try:
        def submit():
            window.search()
            deadline = monotonic() + 4
            while not window.result and monotonic() < deadline:
                root.update()
            assert window.result, window.status.get()

        window.search()
        assert '请填写' in window.status.get()
        window.lots.insert('end', LOT)
        submit()
        assert calls == ['quality-traces/query']
        assert window.result['queries'][0]['meta']['sections'] == ['id_history', 'trend_history']
        assert window.result['queries'][0]['meta']['products'] == ['Z517', 'M626']
        assert window.rows['关联 ID'][0][0] == 'Z517'
        assert window.rows['超规明细'][0][0] == 'Z517'
        assert all(row[3] == 0 for row in window.rows['因子概览'] if row[0] == 'M626')
        assert window.book.tab(window.views['入库预警'].master, 'state') == 'hidden'
        window.keyword.set('does-not-occur')
        assert not window.views['超规明细'].get_children()
        for name, variable in window.modules.items():
            variable.set(name == 'AOI_TT')
        window.invalidate()
        assert window.result is None and window.save.instate(['disabled'])
        window.mode.set('入库预警')
        window.switch()
        assert window.book.tab(window.views['入库预警'].master, 'state') == 'normal'
        window.section.current(0)
        submit()
        assert window.result['queries'][0]['meta']['modules'] == ['AOI_TT']
        assert window.result['queries'][0]['meta']['sections'] == ['id_history']
        assert calls[1:] == ['yield-traces', 'quality-traces/query']
        assert '1 条入库预警' in window.status.get()
        assert window.views['关联 ID'].get_children()
        window.keyword.set(SHEET)
        assert len(window.views['关联 ID'].get_children()) == 1
    finally:
        window.close()



@pytest.mark.parametrize('reason, message', [
    ('membership_unverified', '周期成员未核实'), ('sheet_length', '11 位 Sheet ID'),
    ('batch_unverified', '批次关联未核实'), ('no_batch_evidence', '缺少批次证据'),
    ('material_unverified', '材料实耗批次未核实'), ('source_incomplete', '来源数据不完整'),
    ('unknown_private_code', '数据范围待核实'),
])
def test_safe_coverage_and_evidence(reason, message):
    ui = import_module('skills.trace-id-history.scripts.debug_ui')
    cli = import_module('skills.trace-id-history.scripts.query')
    page = quality_page(dict(product='Z517', sections=['trend_history'], sheet_ids=[SHEET]), complete=False)
    page['coverage'][0].update(status='partial', reason=reason, gaps=[['2026-11-23', '2026-11-29']])
    page['matches'][0]['evidence'] = [dict(measure='CPK', value=1.2, boundary='lower', limit=1.33)]
    result = dict(complete=False, ids={'Z517': {'sheet': {SHEET: []}}}, queries=[page], queried_at='2026-12-10')
    for rendered in [cli.html_report(result), str(ui.tables(result))]:
        assert message in rendered and '2026-11-23 至 2026-11-29' in rendered
        assert 'unknown_private_code' not in rendered and 'CPK 1.2 < 1.33' in unescape(rendered)


def test_client_transport_with_pagination(skill_config):
    cli = import_module('skills.trace-id-history.scripts.query')

    def reply(path, data):
        if path == '/api/v1/yield-traces':
            return 200, source_page('cursor' in data)
        return 200, quality_page(data, more='cursor' not in data)

    with api(reply) as (url, key, calls):
        skill_config.write_text(f'API_URL={url}\nAPI_KEY={key}', encoding='utf8')
        result = cli.run(from_yield=True, limit=1, section='both')
        assert len(calls) == 4 and len(result['queries']) == 1
        assert result['queries'][0]['matches'][0]['source_refs'] == [0, 1]
        assert '入库预警' in cli.html_report(result)
    with pytest.raises(cli.QueryError, match='连接失败'):
        cli.run(product='Z517', sheets=[SHEET])
