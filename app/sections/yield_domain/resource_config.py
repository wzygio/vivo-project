"""Resolve Yield report resources and refresh the submitted product."""

from copy import deepcopy
import math

import streamlit as st

from src.shared_kernel.config_model import AppConfig
from src.shared_kernel.config import ConfigLoader
from app.components.code_selector import DEFAULT_MONTHLY_RATE_THRESHOLD
from src.yield_domain.infrastructure.publication_inputs import config_with_mapping
from src.yield_domain.application.yield_service import YieldAnalysisService
from src.shared_kernel.infrastructure.db_handler import DatabaseManager


def refresh_yield_product(product: str, refresh_days: int) -> bool:
    config = ConfigLoader.load_config(product)
    return YieldAnalysisService.safe_refresh_snapshots(
        DatabaseManager(), config, refresh_days=refresh_days,
    )


def get_code_monthly_rate_threshold() -> float:
    """Load the shared image visibility threshold as a fractional monthly rate."""
    dashboard = ConfigLoader.load_domain_config("yield_domain", "shared").get("dashboard", {})
    if not isinstance(dashboard, dict):
        raise ValueError("Yield dashboard settings must be a mapping")
    value = dashboard.get("code_monthly_rate_threshold", DEFAULT_MONTHLY_RATE_THRESHOLD)
    if isinstance(value, bool):
        raise ValueError("Code monthly rate threshold must be a number in [0, 1]")
    try:
        threshold = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("Code monthly rate threshold must be a number in [0, 1]") from exc
    if not math.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError("Code monthly rate threshold must be a number in [0, 1]")
    return threshold


def get_array_time_query_enabled() -> bool:
    value = ConfigLoader.load_domain_config('yield_domain', 'sheet_lot').get('array_input_time', {}).get('query_enabled', False)
    if not isinstance(value, bool):
        raise ValueError('Yield Array-time switch must be boolean')
    return value


def get_dashboard_resource_config(
    config: AppConfig, resource_revision: str
) -> AppConfig:
    """Read Mapping once per product/revision without mutating the session config."""
    state_key = f"yield_dashboard_mapping_config_{config.data_source.product_code}"
    snapshot = st.session_state.get(state_key)
    if snapshot is None or snapshot["revision"] != resource_revision:
        result = config_with_mapping(config)
        snapshot = {
            "revision": resource_revision,
            "scripts": deepcopy(result.processing.get("mapping_hotspot_script", [])),
        }
        st.session_state[state_key] = snapshot
    else:
        result = config.model_copy(deep=True)
    result.processing["mapping_hotspot_script"] = deepcopy(snapshot["scripts"])
    return result
