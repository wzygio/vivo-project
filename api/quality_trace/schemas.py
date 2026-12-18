"""Source-neutral, typed batch inputs and allowlisted public outputs."""

from datetime import date
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Module = Literal["SPC", "AOI_TT", "AOI_RS", "Q-Time", "IQC_LIFETIME", "IQC_MATERIAL"]
Section = Literal["id_history", "trend_history"]
Identifier = Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[^\s,\p{Cc}，]+$")]


class QualityQuery(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    product: str | None = Field(
        default=None, description="省略时查询全部启用产品", pattern=r"^[A-Za-z0-9_-]{1,64}$"
    )
    sections: tuple[Section, ...] | None = Field(
        default=None, min_length=1, max_length=2, description="省略时自动选择适用项目"
    )
    modules: tuple[Module, ...] = Field(
        default=(), max_length=24, description="省略或空数组表示所选项目下的全部适用模块"
    )
    lot_ids: tuple[Identifier, ...] = Field(default=(), max_length=1000)
    sheet_ids: tuple[Identifier, ...] = Field(default=(), max_length=1000)
    expand_lots: bool = Field(default=False, strict=True, description="仅传 Lot 时，按产品补齐入库片号")
    factors: tuple[str, ...] = Field(default=(), max_length=24)
    history_factory: Literal["ARRAY", "OLED", "TP"] | None = None
    history_start: date | None = None
    history_end: date | None = None
    limit: int = Field(default=200, ge=1, le=500, strict=True)
    cursor: str | None = Field(default=None, min_length=1, max_length=2048)

    @field_validator("lot_ids", "sheet_ids", "sections", "modules")
    @classmethod
    def distinct(cls, values):
        return None if values is None else tuple(dict.fromkeys(values))

    @model_validator(mode="after")
    def batch(self):
        if self.expand_lots and (not self.lot_ids or self.sheet_ids):
            raise ValueError("Lot expansion requires Lot inputs only")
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
    matched_sheet_ids: list[Identifier] = Field(default_factory=list)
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
    product: str
    section: Section
    factor: str
    status: Literal["hit", "no_match", "no_control_limit", "not_applicable", "unavailable", "partial"]
    reason: str = ""
    windows: list[tuple[str, str]] = Field(default_factory=list)
    gaps: list[tuple[str, str]] = Field(default_factory=list)


class Meta(BaseModel):
    product: str | None
    products: tuple[str, ...]
    modules: tuple[Module, ...]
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
    lot_sheets: dict[str, dict[Identifier, list[Identifier]] | None] = Field(default_factory=dict)
