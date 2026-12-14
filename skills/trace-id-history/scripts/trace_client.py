"""Portable HTTP transport and paged queries for authorized quality history."""
from __future__ import annotations

from http.client import HTTPException
import json
import os
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


class QueryError(ValueError):
    """A safe message with no raw request, secret or server traceback."""


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Client:
    def __init__(self):
        self._root = os.getenv('VIVO_TRACE_API_URL', '').strip().rstrip('/')
        self._key = (os.getenv('VIVO_TRACE_API_KEY') or os.getenv('VIVO_API_KEY')
                     or os.getenv('API_KEY') or '').strip()
        try:
            url = urlsplit(self._root)
            if (url.scheme not in {'http', 'https'} or not url.hostname or url.username is not None
                    or url.query or url.fragment or url.port == 0):
                raise ValueError()
        except ValueError:
            raise QueryError('请设置 VIVO_TRACE_API_URL 为可信 API 根地址。') from None
        if not self._key or not self._key.isascii() or not self._key.isprintable():
            raise QueryError('请配置有效的 VIVO_TRACE_API_KEY 查询凭证。')
        self._opener = build_opener(ProxyHandler({}), _NoRedirect())

    def request(self, route, params, *, post=False):
        headers = {'X-API-Key': self._key, 'Accept': 'application/json'}
        url = self._root + '/api/v1/' + route
        body = None
        if post:
            body = json.dumps(params, ensure_ascii=False, allow_nan=False).encode('utf-8')
            headers['Content-Type'] = 'application/json'
        elif params:
            url += '?' + urlencode(params)
        try:
            request = Request(url, data=body, headers=headers)
            with self._opener.open(request, timeout=120) as response:
                if response.status != 200:
                    raise QueryError('接口未完成查询。')
                raw = response.read()
        except HTTPError as exc:
            exc.close()
            message = {401: '查询凭证无效', 403: '超出可查询范围', 410: '结果已过期，请重新查询',
                       413: '结果过大，请缩小范围', 422: '请检查 ID、日期和筛选条件',
                       429: '查询繁忙，请稍后重试',
                       503: '数据暂不可用'}.get(exc.code, '查询未完成')
            raise QueryError(f'{route} 返回 {exc.code}，{message}。') from None
        except (HTTPException, OSError, UnicodeError):
            raise QueryError(f'{route} 连接失败或请求超时。') from None
        try:
            return json.loads(raw)
        except (ValueError, RecursionError):
            raise QueryError('接口未返回有效的 JSON。') from None


def pages(fetch, params, field):
    """Both APIs use a cursor bound to a fixed request."""
    seen = set()
    current = params
    while True:
        page = fetch(current)
        meta, rows = page['meta'], page[field]
        more, cursor = meta['has_more'], meta['next_cursor']
        if (not isinstance(rows, list) or len(rows) != meta['returned_count']
                or not isinstance(meta['complete'], bool) or not isinstance(meta['failed_sources'], list)
                or not isinstance(more, bool) or more != bool(cursor)
                or (more and (not rows or not isinstance(cursor, str) or cursor in seen))):
            raise QueryError('接口分页信息不一致，请重新查询。')
        yield page
        if not more:
            return
        seen.add(cursor)
        current = {**params, 'cursor': cursor}


def quality_query(client, params):
    """Verify all pages before exposing any of one query's evidence."""
    def fetch(body):
        return client.request('quality-traces/query', body, post=True)

    events, seen = [], set()
    result = None
    inputs = {(kind, value) for kind in ('lot', 'sheet') for value in params.get(kind + '_ids', [])}
    for page in pages(fetch, params, 'matches'):
        meta = page['meta']
        if (meta.get('contract_version') != '1' or meta['product'] != params['product']
                or set(meta['sections']) != set(params['sections'])
                or not meta['version'] or not meta['query_id']
                or page['summary']['input_count'] != len(inputs)):
            raise QueryError('响应范围与查询条件不符。')
        stable = {k: meta[k] for k in ('version', 'query_id', 'complete', 'failed_sources')}
        if result is None:
            result = dict(meta=meta.copy(), summary=page['summary'], coverage=page['coverage'], matches=events)
        elif (any(result['meta'][k] != value for k, value in stable.items())
              or result['summary'] != page['summary'] or result['coverage'] != page['coverage']):
            raise QueryError('分页期间查询结果已变更，请重新查询。')
        for event in page['matches']:
            if (event['product'] != params['product'] or event['section'] not in params['sections']
                    or event['source'] not in ('official', 'replay', 'clue')
                    or not event['event_id'] or event['event_id'] in seen or not event['matched_inputs']
                    or any((i['type'], i['id']) not in inputs for i in event['matched_inputs'])):
                raise QueryError('事件重复或与输入不符，请重新查询。')
            seen.add(event['event_id'])
            events.append(event)
    if result['summary']['event_count'] != len(events):
        raise QueryError('明细数量与摘要不一致，请重新查询。')
    result['meta'].update(has_more=False, next_cursor=None, returned_count=len(events))
    return result
