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


def _authorize(query, principal):
    from src.quality_trace_domain.application.history.id_history import FACTORS
    from src.quality_trace_domain.application.history.service import TRENDS

    factories = principal.factories
    if query.history_factory:
        if query.history_factory not in factories:
            raise HTTPException(403, "forbidden")
        factories = (query.history_factory,)
    if not factories or set(query.modules).difference(principal.sub_domains):
        raise HTTPException(403, "forbidden")
    known = {
        "id_history": {f"{d}-{name}": d for d, names in FACTORS.items() for name in names},
        "trend_history": TRENDS,
    }
    permitted = {}
    used = set()
    for section in query.sections or known:
        available = {
            name: domain
            for name, domain in known[section].items()
            if domain in principal.sub_domains
            and (domain != "Q-Time" or name.split("-")[-1] in factories)
            and (not domain.startswith("IQC_") or "OLED" in factories)
        }
        selected = {
            name: domain
            for name, domain in available.items()
            if (not query.modules or domain in query.modules) and (not query.factors or name in query.factors)
        }
        if selected:
            permitted[section] = tuple(selected)
            used.update(selected.values())
    if set(query.modules) - used:
        raise HTTPException(422, "incompatible_filters")
    if query.sections and len(permitted) != len(query.sections):
        if query.modules:
            raise HTTPException(422, "incompatible_filters")
        raise HTTPException(403, "forbidden")
    if not permitted or set(query.factors).difference(*permitted.values()):
        raise HTTPException(403, "forbidden")
    return factories, tuple(d for d in dict.fromkeys(principal.sub_domains) if d in used), permitted


def _project(data, product, factories, permitted, allowed_ids):
    rows = [Match.model_validate(row).model_dump(mode="json") for row in data["matches"]]
    coverage = [
        Coverage.model_validate({"product": product, **item}).model_dump(mode="json")
        for item in data["coverage"]
    ]
    if not coverage:
        raise ValueError("Missing coverage")
    for item in coverage:
        if item["product"] != product or item["factor"] not in permitted.get(item["section"], ()):
            raise ValueError("Invalid source")
    for row in rows:
        if (
            row["product"] != product
            or row["factory"] not in factories
            or row["factor"] not in permitted.get(row["section"], ())
            or any(ref["id"] not in allowed_ids[ref["type"]] for ref in row["matched_inputs"])
        ):
            raise ValueError("Invalid projection")
    return rows, coverage


def register_quality(app: FastAPI, authenticate, enabled_products, clock, reads, snapshots, service):
    if service is None:
        from src.quality_trace_domain.composition import build_history

        service = build_history()

    def run(query, principal, day, products):
        factories, domains, permitted = _authorize(query, principal)
        ids = {"lot": query.lot_ids, "sheet": query.sheet_ids}
        options = {
            name: getattr(query, name)
            for name in ("factors", "history_start", "history_end")
            if getattr(query, name)
        }
        sections = tuple(permitted)
        allowed_ids = {k: set(v) for k, v in ids.items()}
        rows, coverage = [], []
        for product in products:
            try:
                data = service(product, ids, sections, factories, domains, day, **options)
                events, sources = _project(data, product, factories, permitted, allowed_ids)
            except (ValueError, TypeError, KeyError, OSError, OverflowError) as exc:
                LOG.warning("QUALITY_PRODUCT_UNAVAILABLE product=%s cause=%s", product, type(exc).__name__)
                coverage.extend(
                    Coverage(
                        product=product,
                        section=section,
                        factor=factor,
                        status="unavailable",
                        reason="result_unavailable",
                    ).model_dump(mode="json")
                    for section, factors in permitted.items()
                    for factor in factors
                )
            else:
                rows.extend(events)
                coverage.extend(sources)
        relevant = [item for item in coverage if item["status"] != "not_applicable"]
        if not coverage or (relevant and all(item["status"] == "unavailable" for item in relevant)):
            raise ValueError("No usable source")
        failures = list(
            dict.fromkeys(c["factor"] for c in coverage if c["status"] in ("partial", "unavailable"))
        )
        version = signature([products, sections, domains, rows, coverage])
        query_id = signature([query.model_dump(mode="json", exclude={"cursor"}), version])[:24]
        page, cursor = snapshots.page(rows, query, principal, "quality-traces:" + version)
        summary = summarize(rows, coverage, sections, len(query.lot_ids) + len(query.sheet_ids))
        return QualityResponse(
            matches=page,
            coverage=coverage,
            summary=summary,
            meta={
                "product": query.product,
                "products": products,
                "modules": domains,
                "sections": sections,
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
        summary="按 Lot 与 Sheet 批量追溯，可限定产品、项目和模块",
    )
    async def history(query: QualityQuery, principal: Annotated[ApiClient, Security(authenticate)]):
        try:
            products = tuple(
                dict.fromkeys(
                    p
                    for p in enabled_products()
                    if p in principal.products and (query.product is None or p == query.product)
                )
            )
            if not products:
                raise HTTPException(403, "forbidden")
            day = clock().astimezone(ZoneInfo("Asia/Shanghai")).date()
            return await reads.run(run, query, principal, day, products)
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
