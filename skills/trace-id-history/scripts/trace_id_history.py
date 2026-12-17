"""Optional Yield ID source. No production data or deployment files are read."""
if __package__:
    from .trace_client import QueryError, pages
else:
    from trace_client import QueryError, pages


def _id(text):
    if not isinstance(text, str) or not text.strip():
        raise QueryError('入库记录中的编号无效。')
    return text.strip()


def trace_input(fetch, params):
    """Build typed ID -> all zero-based source indexes, including shared IDs."""
    fields = ('product', 'kind', 'factory', 'defect_group', 'defect_desc', 'start_date', 'end_date')
    filters = {key: params[key] for key in fields if params.get(key)}
    result = dict(complete=True, traces=[], ids={}, failed_sources=[], yield_filters=filters)
    for page in pages(fetch, params, 'data'):
        meta = page['meta']
        period = [meta['period_start'], meta['period_end_exclusive']]
        if result.setdefault('period', period) != period:
            raise QueryError('入库分页期间查询周期变更，请重新查询。')
        result.setdefault('yield_read_at', meta['read_at'])
        if not meta['complete'] or meta['failed_sources']:
            result['complete'] = False
            for failure in meta['failed_sources']:
                if failure not in result['failed_sources']:
                    result['failed_sources'].append(failure)
        for trace in page['data']:
            product = _id(trace['product'])
            if params.get('product') and params['product'] != product:
                raise QueryError('入库产品与请求不一致。')
            index = len(result['traces'])
            result['traces'].append(trace)
            if not trace['lots']:
                result['complete'] = False
                continue
            ids = result['ids'].setdefault(product, {'lot': {}, 'sheet': {}})
            for lot in trace['lots']:
                if not isinstance(lot['sheet_ids'], list):
                    raise QueryError('入库记录中的选片信息无效。')
                for kind, values in [('lot', [lot['lot_id']]), ('sheet', lot['sheet_ids'])]:
                    for value in values:
                        refs = ids[kind].setdefault(_id(value), [])
                        if not refs or refs[-1] != index:
                            refs.append(index)
    result['yield_complete'] = result['complete']
    return result


def from_yield(client, product, filters):
    return trace_input(lambda p: client.request('yield-traces', p),
                       {**({'product': product} if product else {}), **filters})
