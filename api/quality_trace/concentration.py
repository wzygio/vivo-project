"""Authenticated, bounded selection analysis. No raw measurements cross HTTP."""
from datetime import date
import logging
from typing import Annotated, Literal, get_args
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Security
from pydantic import BaseModel, ConfigDict, Field, field_validator

from api.anomaly.limits import ReadBusy, ReadTimeout
from api.anomaly.settings import ApiClient
from src.quality_trace_domain.application.concentration.service import ResultLimit

Module = Literal["SPC", "AOI_TT", "AOI_RS", "Q-Time"]
Factory = Literal["ARRAY", "OLED", "TP"]
Sheet = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{11}$")]


class Selection(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    sheet_ids: tuple[Sheet, ...] = Field(min_length=1, max_length=1000)
    product: str | None = Field(None, pattern=r"^[A-Za-z0-9_-]{1,64}$")
    module: Module | None = None
    factory: Factory | None = None

    @field_validator("sheet_ids")
    @classmethod
    def distinct(cls, ids: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(dict.fromkeys(ids))


class Scope(BaseModel):
    product: str
    module: Module
    factory: Factory


class Coverage(Scope):
    status: Literal["ok", "no_match", "unavailable", "partial"]
    start: date | None = None
    end: date | None = None
    matched_sheets: int = Field(ge=0)
    chamber_count: int = Field(default=0, ge=0)


class Group(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False)
    label: str
    count: int = Field(ge=0)
    share: float = Field(ge=0, le=1)
    value: float | None
    cpk: float | None
    cpm: float | None
    baseline: float | None
    decision: Literal["concentrated", "not_concentrated", "insufficient"]


class Series(Scope):
    step_id: str
    parameter: str
    dimension: Literal["day", "week", "chamber"]
    period: str
    unit: Literal["Sheet", "Glass", "Lot"]
    groups: list[Group] = Field(min_length=1)


class Analysis(BaseModel):
    input_count: int
    complete: bool
    coverage: list[Coverage] = Field(min_length=1)
    series: list[Series]


def register_concentration(app: FastAPI, authenticate, enabled_products, clock, reads, service):
    if service is None:
        from src.quality_trace_domain.composition import build_concentration
        service = build_concentration()

    def execute(selection: Selection) -> Analysis:
        products = tuple(dict.fromkeys(enabled_products()))
        if not products:
            raise HTTPException(503, "service_unavailable")
        if selection.product:
            if selection.product not in products:
                raise HTTPException(422, "product_not_enabled")
            products = (selection.product,)
        modules = (selection.module,) if selection.module else get_args(Module)
        factories = (selection.factory,) if selection.factory else get_args(Factory)
        today = clock().astimezone(ZoneInfo("Asia/Shanghai")).date()
        result = Analysis.model_validate(service(products, modules, factories, selection.sheet_ids, today))
        for item in (*result.coverage, *result.series):
            if item.product not in products or item.module not in modules or item.factory not in factories:
                raise ValueError("Scope mismatch")
        return result

    @app.post("/api/v1/quality-traces/concentration", response_model=Analysis,
              tags=["Quality"], summary="按所选 Sheet 分析过货时间和腔室集中性")
    async def concentration(selection: Selection, principal: Annotated[ApiClient, Security(authenticate)]):
        try:
            return await reads.run(execute, selection)
        except ReadBusy:
            raise HTTPException(429, "reader_busy", headers={"Retry-After": "5"}) from None
        except ReadTimeout:
            raise HTTPException(503, "read_timeout") from None
        except ResultLimit:
            raise HTTPException(413, "result_too_large") from None
        except (OSError, ValueError, TypeError, KeyError, OverflowError) as exc:
            logging.getLogger(__name__).warning("CONCENTRATION_FAILED cause=%s", type(exc).__name__)
            raise HTTPException(503, "result_unavailable") from None
