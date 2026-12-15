"""SPC live inputs for offline capability comparisons and source refresh."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import Protocol

import pandas as pd
import streamlit as st

from src.inline_domain.application.shared.decorated_data import resolve_product_resource_dir
from src.inline_domain.application.spc.capability_decoration_service import prepare_capability_decoration
from src.inline_domain.application.spc.spc_service import exclude_cpm_cpk_parameters
from src.inline_domain.core.monitor.cpk_summary import CPK_DETAIL_COLUMNS, CPK_THRESHOLD, build_current_cpk_detail
from src.shared_kernel.core.report_periods import current_period_windows
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.core.shared.date_exclusion import (
    InlineDateExclusion,
)


class CpkInputSource(Protocol):
    def source_signature(self, products: Iterable[str], scopes: Iterable[str]) -> object: ...

    def read_capability_inputs(
        self, prod_code: str, start_date: object, end_date: object
    ) -> dict[str, object]: ...


@st.cache_data(ttl=ConfigLoader.get_cache_ttl_seconds(), max_entries=32, show_spinner=False)
def _cached_cpk_inputs(
    source_signature: object, products: tuple[str, ...], factories: tuple[str, ...],
    end_date: str, exemptions: tuple[str, ...], resource_dir: str | None,
    *, _source: CpkInputSource,
    date_exclusion: InlineDateExclusion | None = None,
) -> dict[str, pd.DataFrame]:
    """Cache native frames only; configuration signatures invalidate computations."""
    as_of = pd.Timestamp(end_date)
    start = min(window.start for window in current_period_windows(as_of))
    frames = []
    for product in products:
        payload = _source.read_capability_inputs(
            product, start.date().isoformat(), as_of.date().isoformat(),
        )
        if payload.get("spec_empty", False):
            raise ValueError(f"{product} 的 SPC 规格为空，无法生成 CPK 汇总")
        features = payload.get("sheet_features_df")
        if not isinstance(features, pd.DataFrame):
            raise ValueError(f"{product} 的 CPK 输入缺少 Sheet 特征")
        features = exclude_cpm_cpk_parameters(features, exemptions)
        if not features.empty:
            features = features[features["factory"].isin(factories)].copy()
        detail = build_current_cpk_detail(features, end_date=as_of)
        decoration = prepare_capability_decoration(
            detail, resolve_product_resource_dir(
                product, Path(resource_dir) if resource_dir else None,
            ), persist_files=False, sheet_name=product, metric="cpk",
            **({"workbook_path": ConfigLoader.get_domain_resource_path(
                "inline_domain", "spc_cpk_cpm_decoration", "spc_cpk_cpm_decoration.xlsx",
            )} if resource_dir is None else {}),
        )
        if not decoration.period_capability_df.empty:
            frames.append(decoration.period_capability_df)
    detail = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=CPK_DETAIL_COLUMNS)
    detail["status"] = detail["cpk"].map(
        lambda value: "无法计算" if pd.isna(value) else ("达标" if value >= CPK_THRESHOLD else "预警")
    )
    return {"detail_df": detail}


class CurrentCpkInputs:
    """Expose computed frames only. This live path is never used by the matrix."""

    def __init__(self, source: CpkInputSource, resource_dir: Path | None = None) -> None:
        self._source = source
        self._resource_dir = str(resource_dir) if resource_dir else None

    def read_detail(
        self, products: tuple[str, ...], factories: tuple[str, ...], as_of: pd.Timestamp,
    ) -> pd.DataFrame:
        payload = _cached_cpk_inputs(
            self._source.source_signature(products, ("spc",)),
            products, factories, as_of.date().isoformat(),
            tuple(ConfigLoader.get_spc_capability_param_exemptions()), self._resource_dir,
            _source=self._source, date_exclusion=ConfigLoader.get_inline_data_exclusion(),
        )
        return payload["detail_df"].copy()
