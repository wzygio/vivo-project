"""Streamlit cell cache and optional chart loaders for the automatic alert matrix."""
from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date
from typing import Any

import pandas as pd
import streamlit as st
from pydantic import ValidationError

from src.shared_kernel.infrastructure.indicator_cache import get_indicator_product_revision
from app.sections.yield_domain.group_trend_data import YIELD_SNAPSHOT_SIGNATURE_BASE
from app.sections.shared.alert_results import read_alert_result, alert_result_signature
from src.alert_domain.application.matrix.alert_matrix_service import AlertMatrixContext, compute_cell
from src.alert_domain.composition import query_alert_matrix
from src.alert_domain.core.matrix.registry import MATRIX_ROWS, get_alert_matrix_week_start
from src.alert_domain.infrastructure.matrix.alert_matrix_snapshot import DailyMatrixSnapshot
from src.indicator_domain.application.qtime.cached_monitoring import (
    MISSING_DECISION_FILE_STAT,
    get_cached_shop_monitoring,
    get_qtime_decision_file_stat,
)
from src.indicator_domain.composition import build_qtime_service
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.data_health import attach_data_health, make_data_health
from src.shared_kernel.infrastructure.db_handler import DatabaseManager

QTIME_SHOPS: tuple[str, ...] = ("ARRAY", "OLED", "TP")
# 同一指标 revision 同步失效；只读/资源版本等参数相同才复用 L2 条目。
MATRIX_CACHE_BASE_SIGNATURE = "alert_matrix_board_v2_health"


def build_default_signature_components(products: Sequence[str]) -> dict[str, Any]:
    """诊断用逐单元格输入签名映射；不再用作整板缓存键。"""
    return {
        f"{row.row_key}|{product}": build_cell_source_signature(row.row_key, product)
        for row in MATRIX_ROWS for product in products
    }


def build_cell_source_signature(row_key: str, product: str, reference_date: date | None = None) -> str:
    """Use the exact display policy/file signature used by each report consumer."""
    return alert_result_signature(row_key, product, reference_date or date.today())


def load_all_product_qtime_monitoring(
    db_manager: DatabaseManager,
    reference_date: date,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Optional chart input from the original full-shop monitoring service.

    This helper is never used by production matrix state or saved alert reads.
    Charts may request its independently cached full-shop frames on demand.
    """
    service = build_qtime_service(db_manager)
    stat = get_qtime_decision_file_stat(service.decoration_path)
    mtime_ns, size = stat if stat is not None else MISSING_DECISION_FILE_STAT
    details_frames: list[pd.DataFrame] = []
    alerts_frames: list[pd.DataFrame] = []
    health_by_shop: dict[str, dict] = {}
    for shop in QTIME_SHOPS:
        try:
            result = get_cached_shop_monitoring(
                service,
                shop=shop,  # type: ignore[arg-type]
                as_of=reference_date,
                decision_mtime_ns=mtime_ns,
                decision_size=size,
            )
        except ValidationError:
            health_by_shop[shop] = make_data_health("unknown")
            continue  # 厂别无站点：与既有 skip 行为一致
        health_by_shop[shop] = dict(result.data_health)
        details_frames.append(result.details)
        alerts_frames.append(result.alerts.assign(shop=shop))
    details_df = (
        pd.concat(details_frames, ignore_index=True) if details_frames else pd.DataFrame()
    )
    alerts_df = (
        pd.concat(alerts_frames, ignore_index=True) if alerts_frames else pd.DataFrame()
    )
    # A missing/stale shop must not disappear during concat and produce green cells.
    states = [item["status"] for item in health_by_shop.values()]
    status = "fresh" if states and all(item == "fresh" for item in states) else "unknown"
    if "stale" in states:
        status = "stale"
    for frame in (details_df, alerts_df):
        attach_data_health(frame, make_data_health(status))
        frame.attrs["data_health_by_shop"] = health_by_shop
    return details_df, alerts_df


def build_default_matrix_context(
    products: Sequence[str],
    *,
    reference_date: date,
) -> AlertMatrixContext:
    """Inject the same file-only display consumer used by report pages."""
    return AlertMatrixContext(reference_date=reference_date, alert_result_loader=read_alert_result)


@st.cache_data(
    show_spinner=False,
    max_entries=1024,
    ttl=ConfigLoader.get_cache_ttl_seconds(),
)
def _cached_alert_matrix_cell(
    row_key: str,
    product: str,
    week_start: str,
    signature: str,
    revision: str,
    _loader: Callable[[], dict[str, Any]],
) -> dict[str, Any]:
    """Independent indicator/product result; loader executes only for this cell's miss."""
    return compute_cell(row_key, product, week_start, signature, revision, _loader)


def get_cached_alert_matrix(
    *,
    reference_date: date | None = None,
    products: Sequence[str] | None = None,
    _context_factory: Callable[[], AlertMatrixContext] | None = None,
    _signature_provider: Callable[[str, str], str] | None = None,
    _revision_provider: Callable[[str, str], str] | None = None,
    _snapshot_store: DailyMatrixSnapshot | None = None,
    reuse_snapshot: bool = True,
) -> dict[str, Any]:
    """矩阵 payload 的缓存入口（普通 rerun 命中缓存，签名/周变化才重建）。"""
    product_tuple = (
        tuple(products)
        if products is not None
        else tuple(ConfigLoader.get_enabled_products())
    )
    reference = reference_date or date.today()
    factory = _context_factory or (
        lambda: build_default_matrix_context(product_tuple, reference_date=reference)
    )
    source_signature = _signature_provider or (
        lambda row, product: build_cell_source_signature(row, product, reference)
    )
    revision_provider = _revision_provider or get_indicator_product_revision
    context = factory()  # construction is lazy: no DB/SPC/Yield calculation here
    # Custom providers are isolated unless they explicitly inject a store.
    production = all(provider is None for provider in (
        _context_factory, _signature_provider, _revision_provider,
    ))
    return query_alert_matrix(
        products=product_tuple, reference_date=reference, context=context,
        signature=source_signature, revision=revision_provider, snapshot=_snapshot_store,
        reuse_snapshot=reuse_snapshot and (production or _snapshot_store is not None),
        cache=_cached_alert_matrix_cell,
    )


def get_alert_matrix_cached_funcs() -> list:
    """兼容入口：整板不应全局清理任何指标缓存，改用定向 revision。"""
    # The aggregate page must never clear shared application caches globally.
    # Refresh is driven exclusively by the selected indicator/product revision.
    return []
