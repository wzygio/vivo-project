"""Shared stateless decorated-feature pipeline for the SPC/CTQ/monitor services.

This module is the single shared computation point of the inline domain:
each module keeps its own repository<->service pair, but all of them route
Sheet OOS decoration + Sheet feature computation through the cached
``fetch_decorated_features`` function below so identical (product, scope,
window) requests hit the same cache entry across modules.

Cache-boundary rules follow ADR-0001: the returned dict only contains
native DataFrames / dicts / strings / booleans.
"""

from __future__ import annotations

import logging

import pandas as pd
import streamlit as st

from src.inline_domain.application.shared.decorated_data import (
    _preprocess_sheet_features_by_type,
    prepare_decorated_data,
    resolve_product_resource_dir,
    resolve_scope_decoration_path,
)
from src.inline_domain.application.shared.oos_history_service import OosHistoryService
from src.inline_domain.application.shared.ooc_decoration_service import persist_ooc_facts
from src.inline_domain.application.shared.throughput_persistence import (
    persist_throughput_facts,
)
from src.inline_domain.core.shared.sheet_ooc_decoration import (
    OOC_KEY_COLUMNS,
    build_sheet_ooc_detail,
)
from src.inline_domain.application.spc.dtos import SpcQueryConfig
from src.inline_domain.application.spc.ports import SpcDataPort
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.core.shared.date_exclusion import InlineDateExclusion
from src.inline_domain.core.spc.spc_point_decoration import SpcPointDecorationPolicy

logger = logging.getLogger(__name__)

SCOPE_SPC = "spc"
SCOPE_CTQ = "ctq"
SCOPE_NONE = "none"

# scope -> data_type filter used when pulling prepared measurements:
# spc/ctq scopes fetch only their own parameter type (the existing contract
# of the two report services); "none" performs no filtering (the caller,
# e.g. the monitor AOI group, decides which rows to feed in).
_DATA_TYPE_FILTER_BY_SCOPE = {
    SCOPE_SPC: "SPC",
    SCOPE_CTQ: "CTQ",
    SCOPE_NONE: "ALL",
}


class InMemoryFeaturesSource:
    """SpcDataPort-shaped adapter over pre-fetched prepared data.

    The monitor already pulls ALL prepared measurements per product and then
    groups them by ``data_type``; this adapter serves a single group (plus the
    product spec limits) to ``fetch_decorated_features`` without re-fetching.
    The window filter inside the cached function is idempotent on
    already-windowed data.
    """

    def __init__(self, measurements_df: pd.DataFrame, spec_df: pd.DataFrame) -> None:
        self._measurements_df = measurements_df
        self._spec_df = spec_df

    def get_spc_measurements(
        self, config: SpcQueryConfig, force_refresh: bool = False
    ) -> pd.DataFrame:
        return self._measurements_df.copy()

    def get_spc_spec_limits(self, prod_code: str) -> pd.DataFrame:
        return self._spec_df.copy()


def _empty_features_payload(spec_empty: bool = True, source_coverage: dict | None = None) -> dict[str, object]:
    return {
        "sheet_features_df": pd.DataFrame(),
        "raw_measurements_df": pd.DataFrame(),
        "spec_empty": spec_empty,
        "sheet_oos_decoration": None,
        "spc_source_coverage": source_coverage,
    }


@st.cache_data(
    show_spinner=False,
    max_entries=32,
    ttl=ConfigLoader.get_cache_ttl_seconds(),
)
def fetch_decorated_features(
    _features_source: SpcDataPort,
    prod_code: str,
    scope: str,
    start_date: str,
    end_date: str,
    snapshot_signature: str = "",
    product_revision: str = "",
    decision_signature: str = "",
    sheet_features_start_date: str = "",
    date_exclusion: InlineDateExclusion | None = None,
    spc_point_policy: SpcPointDecorationPolicy | None = None,
    point_decoration_signature: str = "",
    spc_decoration_exemptions: tuple[str, ...] | None = None,
) -> dict[str, object]:
    """Fetch prepared measurements, apply the scope's decoration calibre, compute features.

    SPC points pass through traditional OOS clipping before the time-scoped central band.
    Cache key = (prod_code, scope, start_date, end_date, snapshot_signature,
    product_revision, decision_signature, sheet_features_start_date, date_exclusion,
    spc_point_policy, point_decoration_signature, spc_decoration_exemptions);
    resolved date exclusion invalidates the projection cache; adapters enforce it
    before this function receives measurements. ``_features_source`` is
    underscore-prefixed and therefore excluded from hashing (same pattern as
    the existing ``_db_manager``/``_data_port`` arguments). Identical windows
    share one cache entry across modules; different windows cache separately
    (correctness first). 决策签名变化（用户编辑 ``__flags``）或产品 revision
    变化（页头刷新缓存）都会产生新缓存条目，从而触发当前明细重建。

    ``scope`` selects the decoration calibre:
    - ``"spc"``: ``resources/inline_domain/spc_sheet_oos_decoration.xlsx`` (sheet = product);
    - ``"ctq"``: ``resources/inline_domain/ctq_sheet_oos_decoration.xlsx`` (sheet = product,
      missing sheet = empty decoration semantics, handled by the engine);
    - ``"none"``: decoration skipped entirely, only preprocess feature
      computation (same exemption as aoi_tt).

    Audit-file persistence: ``prepare_decorated_data`` runs with
    ``persist=True`` so the user-maintained decoration workbook is (re)written
    once per cache miss; cache hits return the computed payload without
    rewriting the workbook. spc/ctq scope 下还会把
    ``product_revision``/``decision_signature`` 透传到 core 刷新门控，
    由 meta + TTL 4h 判定是否真正落盘。

    Returns a native-payload dict (ADR-0001): decorated sheet_features_df,
    decorated raw_measurements_df, ``spec_empty`` flag, and the decoration
    payload (decoration_df / decoration_path / decoration_sheet /
    decision_sheet / decision_df / refresh_reason) or None.

    SPC can bound Sheet features separately from historical points. OOC and
    throughput coverage then starts at that feature boundary, so a short
    report cannot replace older history with incomplete facts.
    """
    del point_decoration_signature  # Rule version participates in the cache key only.
    normalized_scope = (scope or "").strip().lower()
    if normalized_scope not in _DATA_TYPE_FILTER_BY_SCOPE:
        raise ValueError(f"unknown decoration scope: {scope!r}")
    spc_exemption_kwargs = (
        {"exempt_param_name_contains": spc_decoration_exemptions}
        if normalized_scope == SCOPE_SPC and spc_decoration_exemptions is not None else {}
    )
    if sheet_features_start_date and normalized_scope != SCOPE_SPC:
        raise ValueError("A separate Sheet feature window is supported only for SPC")
    persist_shared_history = bool(
        getattr(_features_source, "supports_shared_history_persistence", False)
    )

    fetch_config = SpcQueryConfig(
        prod_code=prod_code,
        start_date=start_date,
        end_date=end_date,
        data_type_filter=_DATA_TYPE_FILTER_BY_SCOPE[normalized_scope],
    )
    measurements_df = _features_source.get_spc_measurements(fetch_config)
    source_coverage = measurements_df.attrs.get("spc_source_coverage")
    if normalized_scope == SCOPE_SPC and not measurements_df.empty:
        measurements_df = ConfigLoader.get_report_cutoff_policy().filter_frame(
            measurements_df, "sheet_start_time",
        )
    spec_df = _features_source.get_spc_spec_limits(prod_code)
    coverage_start, coverage_end = OosHistoryService.inclusive_date_window(
        max(start_date, sheet_features_start_date), end_date
    )
    if measurements_df.empty:
        if (
            persist_shared_history
            and normalized_scope != SCOPE_NONE
            and prod_code in ConfigLoader.get_enabled_products()
        ):
            product_dir = resolve_product_resource_dir(prod_code, scope=normalized_scope)
            persist_ooc_facts(
                scope=normalized_scope,
                prod_code=prod_code,
                detail_df=build_sheet_ooc_detail(pd.DataFrame()),
                key_columns=OOC_KEY_COLUMNS,
                workbook_path=resolve_scope_decoration_path(normalized_scope, alarm_type="ooc"),
                product_dir=product_dir,
                coverage_start=coverage_start,
                coverage_end=coverage_end,
                product_revision=product_revision,
                decision_signature=decision_signature,
                **spc_exemption_kwargs,
            )
            persist_throughput_facts(
                scope=normalized_scope,
                prod_code=prod_code,
                details=pd.DataFrame(),
                event_time_column="sheet_start_time",
                item_id_column="sheet_id",
                product_dir=product_dir,
                coverage_start=coverage_start,
                coverage_end=coverage_end,
            )
        return _empty_features_payload(spec_empty=spec_df.empty, source_coverage=source_coverage)

    if "sheet_start_time" in measurements_df.columns:
        measurements_df = measurements_df.copy()
        measurements_df["sheet_start_time"] = pd.to_datetime(
            measurements_df["sheet_start_time"], errors="coerce"
        )
        start_dt = pd.to_datetime(start_date, errors="coerce")
        end_dt = pd.to_datetime(end_date, errors="coerce") + pd.Timedelta(days=1)
        measurements_df = measurements_df[
            (measurements_df["sheet_start_time"] >= start_dt)
            & (measurements_df["sheet_start_time"] < end_dt)
        ].copy()
        if measurements_df.empty:
            if (
                persist_shared_history
                and normalized_scope != SCOPE_NONE
                and prod_code in ConfigLoader.get_enabled_products()
            ):
                product_dir = resolve_product_resource_dir(prod_code, scope=normalized_scope)
                persist_ooc_facts(
                    scope=normalized_scope,
                    prod_code=prod_code,
                    detail_df=build_sheet_ooc_detail(pd.DataFrame()),
                    key_columns=OOC_KEY_COLUMNS,
                    workbook_path=resolve_scope_decoration_path(normalized_scope, alarm_type="ooc"),
                    product_dir=product_dir,
                    coverage_start=coverage_start,
                    coverage_end=coverage_end,
                    product_revision=product_revision,
                    decision_signature=decision_signature,
                    **spc_exemption_kwargs,
                )
                persist_throughput_facts(
                    scope=normalized_scope,
                    prod_code=prod_code,
                    details=pd.DataFrame(),
                    event_time_column="sheet_start_time",
                    item_id_column="sheet_id",
                    product_dir=product_dir,
                    coverage_start=coverage_start,
                    coverage_end=coverage_end,
                )
            return _empty_features_payload(spec_empty=spec_df.empty, source_coverage=source_coverage)

    if normalized_scope == SCOPE_NONE:
        # 免修饰口径：只做 preprocess 特征计算（与 aoi_tt 一致）。
        features_df = _preprocess_sheet_features_by_type(measurements_df, spec_df)
        return {
            "sheet_features_df": features_df,
            "raw_measurements_df": measurements_df,
            "spec_empty": spec_df.empty,
            "sheet_oos_decoration": None,
            "spc_source_coverage": source_coverage,
        }

    decorated_data = prepare_decorated_data(
        raw_measurements_df=measurements_df,
        spec_df=spec_df,
        prod_code=prod_code,
        scope=normalized_scope,
        persist=True,
        product_revision=product_revision,
        decision_signature=decision_signature,
        **({"sheet_features_start_date": sheet_features_start_date} if sheet_features_start_date else {}),
        **({"spc_point_policy": spc_point_policy} if normalized_scope == SCOPE_SPC else {}),
        **({"spc_decoration_exemptions": spc_decoration_exemptions} if spc_exemption_kwargs else {}),
    )
    decoration_result = decorated_data.sheet_oos_decoration_result
    product_dir = resolve_product_resource_dir(prod_code, scope=normalized_scope)
    if not spec_df.empty and persist_shared_history:
        persist_ooc_facts(
            scope=normalized_scope,
            prod_code=prod_code,
            detail_df=build_sheet_ooc_detail(
                decorated_data.original_sheet_features_df
                if decorated_data.original_sheet_features_df is not None
                else pd.DataFrame()
            ),
            key_columns=OOC_KEY_COLUMNS,
            workbook_path=resolve_scope_decoration_path(normalized_scope, alarm_type="ooc"),
            product_dir=product_dir,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            product_revision=product_revision,
            decision_signature=decision_signature,
            **spc_exemption_kwargs,
        )
    elif spec_df.empty:
        logger.warning(
            "[shared] Skip OOC ledger update for %s/%s: specifications are empty",
            normalized_scope,
            prod_code,
        )
    if persist_shared_history:
        persist_throughput_facts(
            scope=normalized_scope,
            prod_code=prod_code,
            details=(
                decorated_data.original_sheet_features_df
                if decorated_data.original_sheet_features_df is not None
                else pd.DataFrame()
            ),
            event_time_column="sheet_start_time",
            item_id_column="sheet_id",
            product_dir=product_dir,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
        )
    logger.info(
        "[shared] decorated features prepared: prod=%s scope=%s features=%s refresh_reason=%s",
        prod_code,
        normalized_scope,
        len(decorated_data.sheet_features_df),
        decoration_result.refresh_reason,
    )
    return {
        "sheet_features_df": decorated_data.sheet_features_df,
        "raw_measurements_df": decorated_data.raw_measurements_df,
        "spec_empty": spec_df.empty,
        "sheet_oos_decoration": {
            "decoration_df": decoration_result.decoration_df,
            "decoration_path": str(decoration_result.decoration_path),
            "decoration_sheet": decoration_result.decoration_sheet,
            "decision_sheet": decoration_result.decision_sheet,
            "decision_df": decoration_result.decision_df,
            "refresh_reason": decoration_result.refresh_reason,
        },
        "spc_source_coverage": source_coverage,
    }
