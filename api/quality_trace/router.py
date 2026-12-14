"""Only explicit IDs enter this API. Authentication and budgets belong to the host."""

import logging
from typing import Annotated
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Security

from api.anomaly.limits import ReadBusy, ReadTimeout
from api.anomaly.pagination import CursorError, SnapshotExpired, SnapshotLimit
from api.anomaly.settings import ApiClient
from api.quality_trace.schemas import Coverage, Match, QualityQuery, QualityResponse
from src.quality_trace_domain.core.history.events import signature, summarize

LOG = logging.getLogger(__name__)
SUPPORTED = {"SPC", "AOI_TT", "AOI_RS", "Q-Time", "IQC_LIFETIME", "IQC_MATERIAL"}


def _authorize(query, principal):
    from src.quality_trace_domain.application.history.id_history import FACTORS
    from src.quality_trace_domain.application.history.service import TRENDS

    factories = principal.factories
    if query.history_factory:
        if query.history_factory not in factories:
            raise HTTPException(403, "forbidden")
        factories = (query.history_factory,)
    domains = tuple(d for d in principal.sub_domains if d in SUPPORTED)
    known = {
        "id_history": {f"{d}-{name}": d for d, names in FACTORS.items() for name in names},
        "trend_history": TRENDS,
    }
    permitted = {}
    for section in query.sections:
        selected = {
            name
            for name, domain in known[section].items()
            if domain in domains
            and (not query.factors or name in query.factors)
            and (domain != "Q-Time" or name.split("-")[-1] in factories)
            and (not domain.startswith("IQC_") or "OLED" in factories)
        }
        if not selected:
            raise HTTPException(403, "forbidden")
        permitted[section] = selected
    if set(query.factors) - set.union(*permitted.values()):
        raise HTTPException(403, "forbidden")
    return factories, domains, permitted


def register_quality(app: FastAPI, authenticate, enabled_products, clock, reads, snapshots, service):
    if service is None:
        from src.quality_trace_domain.composition import build_history

        service = build_history()

    def run(query, principal, day):
        factories, domains, permitted = _authorize(query, principal)
        ids = {"lot": query.lot_ids, "sheet": query.sheet_ids}
        options = {
            name: getattr(query, name)
            for name in ("factors", "history_start", "history_end")
            if getattr(query, name)
        }
        data = service(query.product, ids, query.sections, factories, domains, day, **options)
        rows = [Match.model_validate(row).model_dump(mode="json") for row in data["matches"]]
        coverage = [Coverage.model_validate(item).model_dump(mode="json") for item in data["coverage"]]
        for item in coverage:
            if item["factor"] not in permitted.get(item["section"], ()):
                raise ValueError("Invalid source")
        allowed_ids = {k: set(v) for k, v in ids.items()}
        for row in rows:
            if (
                row["product"] != query.product
                or row["factory"] not in factories
                or row["factor"] not in permitted.get(row["section"], ())
                or any(ref["id"] not in allowed_ids[ref["type"]] for ref in row["matched_inputs"])
            ):
                raise ValueError("Invalid projection")
        relevant = [item for item in coverage if item["status"] != "not_applicable"]
        if not coverage or (relevant and all(item["status"] == "unavailable" for item in relevant)):
            raise ValueError("No usable source")
        failures = [c["factor"] for c in coverage if c["status"] in ("partial", "unavailable")]
        version = signature([rows, coverage])
        query_id = signature([query.model_dump(exclude={"cursor"}), version])[:24]
        page, cursor = snapshots.page(rows, query, principal, "quality-traces:" + version)
        summary = summarize(rows, coverage, query.sections, len(query.lot_ids) + len(query.sheet_ids))
        return QualityResponse(
            matches=page,
            coverage=coverage,
            summary=summary,
            meta={
                "product": query.product,
                "sections": query.sections,
                "version": version,
                "query_id": query_id,
                "complete": not failures,
                "failed_sources": failures,
                "returned_count": len(page),
                "has_more": bool(cursor),
                "next_cursor": cursor,
            },
        )

    @app.post(
        "/api/v1/quality-traces/query",
        response_model=QualityResponse,
        tags=["Quality"],
        summary="按产品、Lot 与 Sheet 批量追溯超规历史",
    )
    async def history(query: QualityQuery, principal: Annotated[ApiClient, Security(authenticate)]):
        try:
            if query.product not in principal.products or query.product not in enabled_products():
                raise HTTPException(403, "forbidden")
            day = clock().astimezone(ZoneInfo("Asia/Shanghai")).date()
            return await reads.run(run, query, principal, day)
        except ReadBusy:
            raise HTTPException(429, "reader_busy", headers={"Retry-After": "5"}) from None
        except ReadTimeout:
            raise HTTPException(503, "read_timeout") from None
        except CursorError:
            raise HTTPException(422, "invalid_cursor") from None
        except SnapshotExpired:
            raise HTTPException(410, "snapshot_expired") from None
        except SnapshotLimit:
            raise HTTPException(413, "result_too_large") from None
        except (ValueError, TypeError, KeyError, OSError, OverflowError) as exc:
            LOG.warning("QUALITY_RESULT_UNAVAILABLE cause=%s", type(exc).__name__)
            raise HTTPException(503, "result_unavailable") from None
