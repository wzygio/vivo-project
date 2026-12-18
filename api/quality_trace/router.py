"""Only explicit IDs enter this API. Authentication and budgets belong to the host."""

import logging
from typing import Annotated, get_args
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Security

from api.anomaly.limits import ReadBusy, ReadTimeout
from api.anomaly.pagination import CursorError, SnapshotExpired, SnapshotLimit
from api.anomaly.settings import ApiClient
from api.quality_trace.schemas import (
    Coverage,
    Match,
    Module,
    QualityQuery,
    QualityResponse,
)
from src.quality_trace_domain.core.history.events import signature, summarize

LOG = logging.getLogger(__name__)


def _resolve_filters(query: QualityQuery):
    """A valid host key covers all trace modules. Only business filters narrow the reads."""
    from src.quality_trace_domain.application.history.id_history import FACTORS
    from src.quality_trace_domain.application.history.service import TRENDS

    factories = (query.history_factory,) if query.history_factory else ("ARRAY", "OLED", "TP")
    known = {
        "id_history": {f"{d}-{name}": d for d, names in FACTORS.items() for name in names},
        "trend_history": TRENDS,
    }
    selected = {}
    used = set()
    for section in query.sections or known:
        factors = {
            name: domain
            for name, domain in known[section].items()
            if (not query.modules or domain in query.modules)
            and (not query.factors or name in query.factors)
            and (domain != "Q-Time" or name.rsplit("-", 1)[-1] in factories)
            and (not domain.startswith("IQC_") or "OLED" in factories)
        }
        if factors:
            selected[section] = tuple(factors)
            used.update(factors.values())
    if (
        not selected
        or set(query.modules) - used
        or set(query.factors).difference(*selected.values())
        or query.sections
        and len(selected) != len(query.sections)
    ):
        raise HTTPException(422, "incompatible_filters")
    return factories, tuple(name for name in get_args(Module) if name in used), selected


def _project(data, product, factories, selected, allowed_ids):
    rows = [Match.model_validate(row).model_dump(mode="json") for row in data["matches"]]
    coverage = [
        Coverage.model_validate({"product": product, **item}).model_dump(mode="json")
        for item in data["coverage"]
    ]
    if not coverage:
        raise ValueError("Missing coverage")
    for item in coverage:
        if item["product"] != product or item["factor"] not in selected.get(item["section"], ()):
            raise ValueError("Invalid source")
    for row in rows:
        if (
            row["product"] != product
            or row["factory"] not in factories
            or row["factor"] not in selected.get(row["section"], ())
            or any(ref["id"] not in allowed_ids[ref["type"]] for ref in row["matched_inputs"])
        ):
            raise ValueError("Invalid projection")
    return rows, coverage


def register_quality(app: FastAPI, authenticate, enabled_products, clock, reads, snapshots, service):
    if service is None:
        from src.quality_trace_domain.composition import build_history

        service = build_history()

    def run(query, principal, day, products):
        factories, domains, selected = _resolve_filters(query)
        ids = {"lot": query.lot_ids, "sheet": query.sheet_ids}
        options = {
            name: getattr(query, name)
            for name in ("factors", "history_start", "history_end", "expand_lots")
            if getattr(query, name)
        }
        sections = tuple(selected)
        allowed_ids = {k: set(v) for k, v in ids.items()}
        rows, coverage = [], []
        lot_sheets = dict.fromkeys(products) if query.expand_lots else {}
        for product in products:
            try:
                data = service(product, ids, sections, factories, domains, day, **options)
                events, sources = _project(data, product, factories, selected, allowed_ids)
                if query.expand_lots:
                    mapping = data["lot_sheets"]
                    if not set(mapping or {}) <= allowed_ids["lot"]:
                        raise ValueError("Unrequested Lot")
                    lot_sheets[product] = mapping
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
                    for section, factors in selected.items()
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
        if any(mapping is None for mapping in lot_sheets.values()):
            failures.append("lot_sheets")
        version = signature([products, sections, domains, rows, coverage, lot_sheets])
        query_id = signature([query.model_dump(mode="json", exclude={"cursor"}), version])[:24]
        page, cursor = snapshots.page(rows, query, principal, "quality-traces:" + version)
        summary = summarize(rows, coverage, sections, len(query.lot_ids) + len(query.sheet_ids))
        return QualityResponse(
            matches=page,
            lot_sheets=lot_sheets,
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
            products = tuple(dict.fromkeys(enabled_products()))
            if not products:
                raise HTTPException(503, "service_unavailable")
            if query.product is not None:
                if query.product not in products:
                    raise HTTPException(422, "product_not_enabled")
                products = (query.product,)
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
