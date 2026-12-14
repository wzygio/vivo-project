"""A separate API domain sharing the host's identity, limits and cursor store."""
from datetime import date, datetime, time, timedelta
import json
from typing import Annotated
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Query, Security

from api.anomaly.limits import ReadBusy, ReadTimeout
from api.anomaly.pagination import CursorError, SnapshotExpired, SnapshotLimit
from api.anomaly.settings import ApiClient
from api.yield_trace.schemas import TraceMeta, TraceQuery, TraceResponse
from src.shared_kernel.infrastructure.api_workbook_cache import BoundedWorkbookCache

ZONE = ZoneInfo('Asia/Shanghai')


def resolve_period(query: TraceQuery, today: date) -> TraceQuery:
    last_sunday = today - timedelta(days=today.weekday() + 1)
    end = query.end_date or last_sunday
    start = query.start_date or end - timedelta(days=end.weekday())
    if start > end or start > last_sunday or start.year < 1900:
        raise HTTPException(422, 'invalid_request')
    start -= timedelta(days=start.weekday())
    end = min(last_sunday, end)
    end += timedelta(days=6 - end.weekday())
    if (end - start).days >= 53 * 7:
        raise HTTPException(422, 'invalid_request')
    return query.model_copy(update={'start_date': start, 'end_date': end})


def register_trace(app: FastAPI, authenticate, enabled_products, clock, reads, snapshots, settings, service) -> None:
    reader = BoundedWorkbookCache()

    def read_selected(query: TraceQuery, products: tuple, factories: tuple, day: date):
        # Resolve configured resource paths inside the read budget on every request.
        from api.yield_trace.service import build_trace_service
        current = service if service is not None else build_trace_service(reader)
        return current.read(query, products, factories, day, settings.max_snapshot_bytes)

    @app.get('/api/v1/yield-traces', response_model=TraceResponse, tags=['Yield'],
             summary='按完整 ISO 周追溯入库 Lot 和趋势超规对应的 Sheet')
    async def traces(query: Annotated[TraceQuery, Query()],
                     principal: Annotated[ApiClient, Security(authenticate)]) -> TraceResponse:
        if 'Yield' not in principal.sub_domains or (query.factory and query.factory not in principal.factories):
            raise HTTPException(403, 'forbidden')
        try:
            products = tuple(p for p in dict.fromkeys(enabled_products())
                             if p in principal.products and (query.product is None or p == query.product))
        except (ValueError, OSError):
            raise HTTPException(503, 'service_unavailable') from None
        if not products:
            raise HTTPException(403, 'forbidden')
        factories = (query.factory,) if query.factory else principal.factories
        now = clock().astimezone(ZONE)
        resolved = resolve_period(query, now.date())
        try:
            records, failures = await reads.run(read_selected, resolved, products, factories, now.date())
            binding = json.dumps(['yield-traces', products, factories, [f.model_dump() for f in failures]])
            page, cursor = snapshots.page(records, resolved, principal, binding)
        except ReadBusy:
            raise HTTPException(429, 'reader_busy', headers={'Retry-After': '5'}) from None
        except ReadTimeout:
            raise HTTPException(503, 'read_timeout') from None
        except CursorError:
            raise HTTPException(422, 'invalid_cursor') from None
        except SnapshotExpired:
            raise HTTPException(410, 'snapshot_expired') from None
        except (SnapshotLimit, ValueError, TypeError, KeyError, OSError):
            raise HTTPException(503, 'result_unavailable') from None
        return TraceResponse(data=page, meta=TraceMeta(
            status='alert' if records else 'ok', returned_count=len(page),
            period_start=datetime.combine(resolved.start_date, time.min, ZONE).isoformat(),
            period_end_exclusive=datetime.combine(resolved.end_date + timedelta(days=1), time.min, ZONE).isoformat(),
            read_at=now.isoformat(), complete=not failures, failed_sources=failures,
            has_more=cursor is not None, next_cursor=cursor))
