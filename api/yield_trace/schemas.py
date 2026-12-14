"""Public request and response contracts for Yield tracing."""
from datetime import date
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from api.anomaly.schemas import AnomalyQuery

Kind = Literal['lot', 'trend']


class TraceQuery(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True, str_strip_whitespace=True)
    product: str | None = Field(None, max_length=64, pattern=r'^[A-Za-z0-9_-]+$')
    factory: str | None = Field(None, max_length=64)
    kind: Kind | None = None
    defect_group: str | None = Field(None, max_length=128)
    defect_desc: str | None = Field(None, max_length=512)
    lot_id: str | None = Field(None, max_length=128)
    sheet_id: str | None = Field(None, max_length=128)
    start_date: date | None = None
    end_date: date | None = None
    limit: int | None = Field(None, ge=1, le=500)
    cursor: str | None = Field(None, max_length=2048)

    @model_validator(mode='before')
    @classmethod
    def blanks(cls, values: object) -> object:
        if not isinstance(values, dict):
            return values
        return {k: v for k, v in values.items()
                if not (k in cls.model_fields and isinstance(v, str) and not v.strip())}

    @field_validator('start_date', 'end_date', mode='before')
    @classmethod
    def calendar_date(cls, value: object) -> object:
        return AnomalyQuery.calendar_date(value)

    @model_validator(mode='after')
    def pagination(self):
        if self.cursor and not self.limit:
            raise ValueError('Cursor needs a page size')
        return self


class TraceLot(BaseModel):
    model_config = ConfigDict(extra='forbid')
    lot_id: str
    sheet_ids: list[str]
    selection: Literal['concentrated', 'positive', 'none']


class TraceRecord(BaseModel):
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False)
    product: str
    kind: Kind
    factory: str
    iso_week: str
    level: Literal['code', 'group']
    defect_group: str = Field(min_length=1)
    defect_desc: str | None
    warehousing_date: date | None = None
    rate: float = Field(ge=0)
    spec_limit: float | None = None
    previous_rate: float | None = None
    rules: list[str] = Field(default_factory=list)
    lots: list[TraceLot]


class TraceFailure(BaseModel):
    product: str
    kind: Kind
    code: Literal['result_unavailable'] = 'result_unavailable'


class TraceMeta(BaseModel):
    status: Literal['ok', 'alert']
    returned_count: int
    period_start: str
    period_end_exclusive: str
    read_at: str
    timezone: str = 'Asia/Shanghai'
    complete: bool
    failed_sources: list[TraceFailure]
    has_more: bool
    next_cursor: str | None


class TraceResponse(BaseModel):
    data: list[TraceRecord]
    meta: TraceMeta
