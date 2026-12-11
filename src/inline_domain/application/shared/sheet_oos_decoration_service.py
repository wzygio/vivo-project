"""Application orchestration for Inline Sheet OOS decoration."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pandas as pd

from src.inline_domain.core.shared.sheet_oos_decoration import (
    OOS_DECORATION_FILE_NAME,
    apply_sheet_oos_decoration,
    build_sheet_oos_detail,
    get_decision_sheet_name,
    merge_detail_with_decoration_flags,
)
from src.inline_domain.core.spc.spc_point_decoration import (
    SpcPointDecorationPolicy,
    apply_spc_point_decoration,
    normalize_spc_decisions,
)
from src.inline_domain.application.shared.decoration_defaults import (
    load_sheet_oos_decisions,
    persist_sheet_oos_decoration_outcome,
)
from src.inline_domain.application.shared.decoration_ports import SheetDecorationPort
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.core.shared.auto_decoration import release_exempt_parameter_flags


@dataclass(frozen=True)
class SheetOosDecorationResult:
    raw_measurements_df: pd.DataFrame
    decoration_df: pd.DataFrame
    decoration_path: Path
    decoration_sheet: str
    decision_sheet: str = ""
    decision_df: pd.DataFrame | None = None
    refresh_reason: str = ""


def prepare_sheet_oos_decoration(
    raw_measurements_df: pd.DataFrame,
    sheet_features_df: pd.DataFrame,
    product_dir: Path,
    persist_files: bool = True,
    decoration_file_name: str = OOS_DECORATION_FILE_NAME,
    decoration_sheet_name: str | None = None,
    *,
    scope: str | None = None,
    prod_code: str | None = None,
    product_revision: str | None = None,
    decision_signature: str | None = None,
    now: datetime | None = None,
    force: bool = False,
    decoration_port: SheetDecorationPort | None = None,
    point_spec_df: pd.DataFrame | None = None,
    spc_point_policy: SpcPointDecorationPolicy | None = None,
    spc_decoration_exemptions: tuple[str, ...] | None = None,
) -> SheetOosDecorationResult:
    """Load decisions, invoke pure rules, and persist generated audit detail."""
    detail = build_sheet_oos_detail(sheet_features_df)
    exemptions = (
        ConfigLoader.get_spc_decoration_param_exemptions()
        if spc_decoration_exemptions is None else spc_decoration_exemptions
    ) if scope == "spc" else ()
    sheet = decoration_sheet_name or "Sheet1"
    if persist_files:
        persist_outcome = (
            decoration_port.persist_sheet_oos_decoration_outcome
            if decoration_port is not None
            else persist_sheet_oos_decoration_outcome
        )
        outcome = persist_outcome(
            product_dir,
            detail,
            decoration_file_name,
            decoration_sheet_name,
            scope=scope,
            prod_code=prod_code,
            product_revision=product_revision,
            decision_signature=decision_signature,
            now=now,
            force=force,
            alarm_type="oos",
            **({"parameter_column": "param_name", "exempt_param_name_contains": exemptions}
               if scope == "spc" else {}),
        )
        decoration = outcome.decoration_df
        decisions = outcome.decisions_df
        refresh_reason = outcome.refresh_decision.reason
    else:
        load_decisions = (
            decoration_port.load_sheet_oos_decisions
            if decoration_port is not None
            else load_sheet_oos_decisions
        )
        decisions = load_decisions(
            product_dir,
            decoration_file_name,
            decoration_sheet_name,
        )
        decoration = merge_detail_with_decoration_flags(
            detail, decisions, default_flag=ConfigLoader.get_default_decoration_flag(f"{scope or 'spc'}_oos"),
        )
        refresh_reason = ""
    if scope == "spc":
        decisions = normalize_spc_decisions(decisions)
        decoration = release_exempt_parameter_flags(
            normalize_spc_decisions(decoration), "param_name", exemptions,
        )
        resolved_specs = point_spec_df
        if resolved_specs is None:
            spec_columns = [
                column for column in ("prod_code", "step_id", "param_name", "usl", "lsl", "ucl", "lcl", "target")
                if column in sheet_features_df.columns
            ]
            resolved_specs = sheet_features_df[spec_columns].drop_duplicates()
        point_decisions = decisions if persist_files else pd.concat([decisions, decoration], ignore_index=True)
        decorated_points = apply_spc_point_decoration(
            raw_measurements_df, resolved_specs, point_decisions,
            point_policy=spc_point_policy,
            exempt_param_name_contains=exemptions,
        )
    else:
        decorated_points = apply_sheet_oos_decoration(raw_measurements_df, sheet_features_df, decoration)
    return SheetOosDecorationResult(
        raw_measurements_df=decorated_points,
        decoration_df=decoration,
        decoration_path=product_dir / decoration_file_name,
        decoration_sheet=sheet,
        decision_sheet=get_decision_sheet_name(sheet),
        decision_df=decisions,
        refresh_reason=refresh_reason,
    )
