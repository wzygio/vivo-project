"""Unified scope-driven Sheet OOS decoration entry for the inline domain.

Replaces the former per-module wrappers (``spc_data_decoration.py`` /
``ctq_data_decoration.py``): the only difference between the SPC and CTQ
decoration calibres was the workbook file name, so a single scope-parameterized
entry now serves both (see ``references/domain/inline_domain/shared/``).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from src.inline_domain.core.aoi_rs.aoi_rs_decoration import (
    AOI_RS_OOS_DECORATION_FILE_NAME,
)
from src.inline_domain.core.aoi_tt.aoi_tt_decoration import (
    AOI_TT_OOS_DECORATION_FILE_NAME,
)
from src.inline_domain.core.monitor.monitor_calculator import preprocess_sheet_features
from src.inline_domain.core.shared.sheet_oos_decoration import OOS_DECORATION_FILE_NAME
from src.inline_domain.core.spc.spc_point_decoration import SpcPointDecorationPolicy
from src.inline_domain.application.shared.sheet_oos_decoration_service import (
    SheetOosDecorationResult,
    prepare_sheet_oos_decoration,
)
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.application.shared.decoration_defaults import scope_resource_dir
from src.inline_domain.application.shared.decoration_ports import DecorationResourcePort, SheetDecorationPort

logger = logging.getLogger(__name__)

CTQ_OOS_DECORATION_FILE_NAME = "ctq_sheet_oos_decoration.xlsx"

# scope -> 用户维护的修饰工作簿文件名（inline_domain 资源目录下，每产品一个 sheet）
SCOPE_DECORATION_FILE_NAME = {
    "spc": OOS_DECORATION_FILE_NAME,
    "ctq": CTQ_OOS_DECORATION_FILE_NAME,
    "aoi_tt": AOI_TT_OOS_DECORATION_FILE_NAME,
    "aoi_rs": AOI_RS_OOS_DECORATION_FILE_NAME,
}


def resolve_scope_decoration_path(
    scope: str, product_dir: Path | None = None, *, alarm_type: str = "oos",
    resource_port: DecorationResourcePort | None = None,
) -> Path:
    """Preserve explicit directory/port overrides; production uses the full path."""
    scope = scope.strip().lower()
    name = f"{scope}_sheet_{alarm_type}_decoration.xlsx"
    if product_dir is not None:
        return Path(product_dir) / name
    if resource_port is not None:
        path_resolver = getattr(resource_port, "scope_decoration_path", None)
        if path_resolver is not None:
            return Path(path_resolver(scope, alarm_type))
        return Path(resource_port.scope_resource_dir(scope, alarm_type)) / name
    return ConfigLoader.get_domain_resource_path(
        "inline_domain", f"{scope}_sheet_{alarm_type}_decoration", name,
    )


@dataclass(frozen=True)
class DecoratedData:
    """Measurement data after scope-scoped Sheet OOS decoration."""

    raw_measurements_df: pd.DataFrame
    sheet_features_df: pd.DataFrame
    sheet_oos_decoration_result: SheetOosDecorationResult
    original_sheet_features_df: pd.DataFrame | None = None


def resolve_product_resource_dir(
    prod_code: str,
    product_dir: Path | None = None,
    *,
    scope: str | None = "spc",
    resource_port: DecorationResourcePort | None = None,
) -> Path:
    """Resolve the shared resources directory used by the per-sheet decoration workbooks.

    Decoration workbooks use the configured full paths in ``config/global.yaml``
    with one sheet per product;
    ``product_dir`` stays an explicit override for tests.
    """
    if product_dir is not None:
        return product_dir
    if scope is not None:
        return (resource_port.scope_resource_dir(scope) if resource_port is not None else scope_resource_dir(scope))
    return ConfigLoader.get_domain_resource_dir("inline_domain")


def _preprocess_sheet_features_by_type(measure_df: pd.DataFrame, spec_df: pd.DataFrame) -> pd.DataFrame:
    """Preserve the existing data_type isolation used by the auto-warning service."""
    if measure_df.empty:
        return pd.DataFrame()

    if "data_type" not in measure_df.columns:
        return preprocess_sheet_features(measure_df=measure_df, spec_df=spec_df)

    frames: list[pd.DataFrame] = []
    for _, typed_measure_df in measure_df.groupby("data_type", dropna=False):
        features = preprocess_sheet_features(measure_df=typed_measure_df, spec_df=spec_df)
        if not features.empty:
            frames.append(features)

    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def prepare_decorated_data(
    raw_measurements_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    prod_code: str,
    scope: str,
    product_dir: Path | None = None,
    persist: bool = True,
    *,
    product_revision: str = "",
    decision_signature: str = "",
    decoration_port: SheetDecorationPort | None = None,
    resource_port: DecorationResourcePort | None = None,
    sheet_features_start_date: str = "",
    spc_point_policy: SpcPointDecorationPolicy | None = None,
    spc_decoration_exemptions: tuple[str, ...] | None = None,
) -> DecoratedData:
    """Apply scope-specific actions and compute features in the requested window.

    The user-maintained decoration sheet (named after the product) is matched
    against the original out-of-spec Sheets: ``flag=Delete`` removes the matching
    product/station/parameter/Sheet points, ``True`` clips OOS points and
    ``False`` preserves their real values. ``scope`` only selects the workbook
    (``SCOPE_DECORATION_FILE_NAME``); the engine and flag semantics are shared.

    SPC applies Sheet decisions and automatic exemptions to points before features.
    Its central specification band applies within its configured display-date window.
    Its optional ``sheet_features_start_date`` bounds both feature passes; the
    full decorated point window remains available for the historical overview.
    Other scopes retain their tri-state Sheet action semantics.

    ``product_revision``/``decision_signature`` 透传到 core 刷新门控：
    相同 revision + 相同决策签名 + 距成功写入不足 4h 时不重写工作簿；
    缺省为空字符串时 core 自行从决策台账计算签名，门控仍然生效。
    """
    normalized_scope = (scope or "").strip().lower()
    if normalized_scope == "spc" and spc_point_policy is None:
        spc_point_policy = ConfigLoader.get_spc_point_decoration_policy()
    if normalized_scope not in SCOPE_DECORATION_FILE_NAME:
        raise ValueError(f"unknown decoration scope: {scope!r}")

    def feature_points(points: pd.DataFrame) -> pd.DataFrame:
        if not sheet_features_start_date or points.empty:
            return points
        timestamps = pd.to_datetime(points["sheet_start_time"], errors="coerce")
        return points.loc[timestamps.ge(pd.Timestamp(sheet_features_start_date))].copy()

    if sheet_features_start_date and normalized_scope != "spc":
        raise ValueError("A separate Sheet feature window is supported only for SPC")
    original_features_df = _preprocess_sheet_features_by_type(feature_points(raw_measurements_df), spec_df)
    workbook_path = resolve_scope_decoration_path(
        normalized_scope, product_dir, resource_port=resource_port,
    )
    decoration_result = prepare_sheet_oos_decoration(
        raw_measurements_df=raw_measurements_df,
        sheet_features_df=original_features_df,
        product_dir=workbook_path.parent,
        persist_files=persist,
        decoration_file_name=workbook_path.name,
        decoration_sheet_name=prod_code,
        scope=normalized_scope,
        prod_code=prod_code,
        product_revision=product_revision,
        decision_signature=decision_signature,
        decoration_port=decoration_port,
        point_spec_df=spec_df,
        spc_point_policy=spc_point_policy,
        spc_decoration_exemptions=spc_decoration_exemptions,
    )
    # Infrastructure has already excluded dates before either feature pass.
    decorated_features_df = _preprocess_sheet_features_by_type(
        feature_points(decoration_result.raw_measurements_df),
        spec_df,
    )
    logger.info(
        "[shared] Sheet OOS decoration prepared for %s (scope=%s): decorated_features=%s",
        prod_code,
        normalized_scope,
        len(decorated_features_df),
    )
    return DecoratedData(
        raw_measurements_df=decoration_result.raw_measurements_df,
        sheet_features_df=decorated_features_df,
        sheet_oos_decoration_result=decoration_result,
        original_sheet_features_df=original_features_df,
    )
