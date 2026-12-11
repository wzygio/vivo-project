"""Application orchestration for SPC CPK/CPM decoration."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd

from src.inline_domain.core.shared.auto_decoration import release_exempt_parameter_flags
from src.inline_domain.core.spc.cpk_decoration import (
    CAPABILITY_METRIC_CPK,
    CPK_DECORATION_FILE_NAME,
    apply_capability_decoration,
    build_capability_detail,
    capability_anomaly_candidates,
    previous_week_detail,
    merge_capability_detail_with_decoration_flags,
)
from src.inline_domain.application.shared.decoration_defaults import (
    load_capability_decoration,
    persist_capability_decoration,
)
from src.inline_domain.application.shared.decoration_ports import CapabilityDecorationPort
from src.shared_kernel.config import ConfigLoader


@dataclass(frozen=True)
class CpkDecorationResult:
    period_capability_df: pd.DataFrame
    decoration_df: pd.DataFrame
    decoration_path: Path
    decoration_sheet: str


def prepare_capability_decoration(
    period_capability_df: pd.DataFrame,
    product_dir: Path,
    persist_files: bool = True,
    sheet_name: str | None = None,
    metric: str = CAPABILITY_METRIC_CPK,
    reference_date: date | None = None,
    *,
    decoration_port: CapabilityDecorationPort | None = None,
    workbook_path: Path | None = None,
    strict_persistence: bool = False,
    spc_decoration_exemptions: tuple[str, ...] | None = None,
) -> CpkDecorationResult:
    exemptions = (
        ConfigLoader.get_spc_decoration_param_exemptions()
        if spc_decoration_exemptions is None else spc_decoration_exemptions
    )
    reference_date = reference_date or date.today()
    weekly = previous_week_detail(build_capability_detail(period_capability_df, metric), reference_date)
    detail = capability_anomaly_candidates(
        weekly, metric, ConfigLoader.get_spc_capability_alert_min_span_hours(),
    )
    persist_decoration = (
        decoration_port.persist_capability_decoration
        if decoration_port is not None
        else persist_capability_decoration
    )
    load_decoration = (
        decoration_port.load_capability_decoration
        if decoration_port is not None
        else load_capability_decoration
    )
    path_kwargs = {"workbook_path": workbook_path} if workbook_path is not None else {}
    decoration = (
        persist_decoration(
            product_dir, detail, sheet_name, metric,
            computed_detail_df=weekly, reference_date=reference_date,
            **({"raise_on_error": True} if strict_persistence else {}),
            **path_kwargs,
        )
        if persist_files
        else merge_capability_detail_with_decoration_flags(
            detail,
            load_decoration(product_dir, sheet_name, metric, **path_kwargs),
            metric,
            create_replacements=False,
            default_flag=ConfigLoader.get_default_decoration_flag(f"spc_{metric}"),
        )
    )
    effective_decoration = release_exempt_parameter_flags(decoration, "param_name", exemptions)
    return CpkDecorationResult(
        apply_capability_decoration(period_capability_df, effective_decoration, metric),
        decoration,
        Path(workbook_path) if workbook_path is not None else product_dir / CPK_DECORATION_FILE_NAME,
        sheet_name or "Sheet1",
    )


prepare_cpk_decoration = prepare_capability_decoration
