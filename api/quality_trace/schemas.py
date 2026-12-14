"""Source-neutral, typed batch inputs and allowlisted public outputs."""

from datetime import date
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Section = Literal["id_history", "trend_history"]
Identifier = Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[^\s,\p{Cc}，]+$")]


class QualityQuery(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    product: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    sections: tuple[Section, ...] = Field(min_length=1, max_length=2)
    lot_ids: tuple[Identifier, ...] = Field(default=(), max_length=1000)
    sheet_ids: tuple[Identifier, ...] = Field(default=(), max_length=1000)
    factors: tuple[str, ...] = Field(default=(), max_length=24)
    history_factory: Literal["ARRAY", "OLED", "TP"] | None = None
    history_start: date | None = None
    history_end: date | None = None
    limit: int = Field(default=200, ge=1, le=500, strict=True)
    cursor: str | None = Field(default=None, min_length=1, max_length=2048)

    @field_validator("lot_ids", "sheet_ids", "sections")
    @classmethod
    def distinct(cls, values):
        return tuple(dict.fromkeys(values))

    @model_validator(mode="after")
    def batch(self):
        if not 1 <= len(self.lot_ids) + len(self.sheet_ids) <= 1000:
            raise ValueError("Invalid ID count")
        if self.history_start and self.history_end and self.history_start > self.history_end:
            raise ValueError("Invalid history window")
        return self


class InputRef(BaseModel):
    type: Literal["lot", "sheet"]
    id: Identifier


class Evidence(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False)
    measure: str
    value: float | str
    boundary: str
    limit: float | str


class Match(BaseModel):
    product: str
    section: Section
    factor: str
    event_id: str
    source: Literal["official", "replay", "clue"]
    matched_inputs: list[InputRef] = Field(min_length=1)
    entity_type: str = ""
    entity_id: str = ""
    factory: str
    step_id: str = ""
    parameter: str = ""
    occurred_at: str = ""
    period: str = ""
    glass_ids: list[str] = Field(default_factory=list)
    evidence: list[Evidence] = Field(default_factory=list)


class Coverage(BaseModel):
    section: Section
    factor: str
    status: Literal["hit", "no_match", "no_control_limit", "not_applicable", "unavailable", "partial"]
    reason: str = ""
    windows: list[tuple[str, str]] = Field(default_factory=list)
    gaps: list[tuple[str, str]] = Field(default_factory=list)


class Meta(BaseModel):
    product: str
    sections: tuple[Section, ...]
    contract_version: str = "1"
    version: str
    query_id: str
    complete: bool
    failed_sources: list[str]
    returned_count: int
    has_more: bool
    next_cursor: str | None


class Counts(BaseModel):
    event_count: int
    matched_count: int
    official: int
    replay: int
    clue: int


class Summary(BaseModel):
    input_count: int
    event_count: int
    matched_count: int
    by_section: dict[str, Counts]
    by_factor: dict[str, Counts]


class QualityResponse(BaseModel):
    meta: Meta
    matches: list[Match]
    coverage: list[Coverage]
    summary: Summary
