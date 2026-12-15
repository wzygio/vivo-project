"""Live CPK computation with cache-only intermediates and an Excel read model."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

import pandas as pd
import streamlit as st

from src.inline_domain.application.monitor.summary_workbook_service import (
    ALL_FACTORIES, _selection_key,
)
from src.inline_domain.application.shared.decorated_data import resolve_product_resource_dir
from src.inline_domain.application.spc.capability_decoration_service import prepare_capability_decoration
from src.inline_domain.application.spc.spc_service import exclude_cpm_cpk_parameters
from src.inline_domain.core.monitor.cpk_summary import (
    CPK_DETAIL_COLUMNS, CPK_SUMMARY_COLUMNS, CPK_THRESHOLD,
    build_cpk_summary_from_records, build_current_cpk_detail, build_current_cpk_records,
)
from src.inline_domain.core.monitor.period_summary import current_period_windows
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.core.shared.date_exclusion import (
    InlineDateExclusion, exclude_inline_period_records,
)


class CpkInputSource(Protocol):
    def source_signature(self, products: Iterable[str], scopes: Iterable[str]) -> object: ...

    def read_capability_inputs(
        self, prod_code: str, start_date: object, end_date: object
    ) -> dict[str, object]: ...


class CpkWorkbookStore(Protocol):
    def source_signature(self) -> str: ...

    def upsert_current_periods(
        self, rows: pd.DataFrame, *, as_of: pd.Timestamp
    ) -> pd.DataFrame: ...


@dataclass(frozen=True)
class CpkMonitorViewModel:
    summary_df: pd.DataFrame
    detail_df: pd.DataFrame
    refresh_status_df: pd.DataFrame = field(default_factory=pd.DataFrame)
    product_summary_dfs: dict[str, pd.DataFrame] = field(default_factory=dict)
    project_df: pd.DataFrame = field(default_factory=pd.DataFrame)
    period_methods_df: pd.DataFrame = field(default_factory=pd.DataFrame)

    @property
    def monthly_projects_df(self) -> pd.DataFrame:
        keys = ["产品", "所属月份", "厂别", "站点", "参数"]
        if self.project_df.empty:
            return pd.DataFrame(columns=[*keys, "监控周", "预警周", "月判定"])
        projects = self.project_df.sort_values("周度", ascending=False)
        projects["预警周"] = projects["周度"].where(projects["周判定"].eq("预警"))
        result = projects.groupby(keys, as_index=False).agg(
            监控周=("周度", "、".join), 预警周=("预警周", lambda values: "、".join(values.dropna())),
        )
        result["月判定"] = result["预警周"].ne("").map({True: "预警", False: "达标"})
        return result.sort_values("所属月份", ascending=False, kind="stable")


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


class CpkMonitorService:
    def __init__(
        self, source: CpkInputSource, store: CpkWorkbookStore,
        *, product_resource_root: Path | None = None,
    ) -> None:
        self._source = source
        self._store = store
        self._resource_dir = str(product_resource_root) if product_resource_root else None

    def build_dashboard(
        self, *, products: Iterable[str], factories: Iterable[str],
        end_date: object | None = None,
    ) -> CpkMonitorViewModel:
        selected_products = tuple(sorted(set(products)))
        selected_factories = tuple(sorted(set(factories)))
        as_of = pd.Timestamp(end_date if end_date is not None else pd.Timestamp.today()).normalize()
        if not selected_products or not selected_factories:
            return CpkMonitorViewModel(
                build_cpk_summary_from_records(pd.DataFrame(columns=CPK_SUMMARY_COLUMNS), end_date=as_of),
                pd.DataFrame(columns=[*CPK_DETAIL_COLUMNS, "status"]),
            )
        date_exclusion = ConfigLoader.get_inline_data_exclusion()
        payload = _cached_cpk_inputs(
            self._source.source_signature(selected_products, ("spc",)),
            selected_products, selected_factories, as_of.date().isoformat(),
            tuple(ConfigLoader.get_spc_capability_param_exemptions()), self._resource_dir,
            _source=self._source,
            date_exclusion=date_exclusion,
        )
        factory_key = _selection_key(selected_factories, ALL_FACTORIES)
        rows = build_current_cpk_records(
            payload["detail_df"], products=selected_products,
            factory_key=factory_key, end_date=as_of,
        )
        rows = exclude_inline_period_records(
            rows, date_exclusion, as_of=as_of,
            factory_column="厂别", period_type_column="周期类型", period_label_column="时间标签",
        )
        persisted = self._store.upsert_current_periods(rows, as_of=as_of)
        selected = persisted[persisted["产品"].isin(selected_products)
                             & persisted["监控类型"].eq("SPC")
                             & persisted["厂别"].eq(factory_key)]
        selected = exclude_inline_period_records(
            selected, date_exclusion, as_of=as_of,
            factory_column="厂别", period_type_column="周期类型", period_label_column="时间标签",
        )
        return CpkMonitorViewModel(
            build_cpk_summary_from_records(selected, end_date=as_of, expected_products=selected_products),
            payload["detail_df"].copy(),
        )
