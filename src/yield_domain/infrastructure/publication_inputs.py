"""Yield inputs shared by scheduled publication and the session-cached report."""
from src.shared_kernel.config_model import AppConfig
from src.shared_kernel.infrastructure.indicator_cache import build_indicator_product_cache_signature
from src.yield_domain.application.excel_service import ExcelService


YIELD_SNAPSHOT_SIGNATURE_BASE = "yield_dashboard_manual_refresh_v1"
YIELD_SOURCE_INDICATOR = "yield_report_source"


def build_yield_source_signature(product_code: str) -> str:
    """Only report refresh advances shared inputs; display indicators stay separate."""
    return build_indicator_product_cache_signature(
        YIELD_SNAPSHOT_SIGNATURE_BASE + "|shared-inputs-v2", product_code,
        (YIELD_SOURCE_INDICATOR,),
    )


def config_with_mapping(config: AppConfig) -> AppConfig:
    """Apply workbook mapping to a private copy without requiring a Streamlit session."""
    result = config.model_copy(deep=True)
    ExcelService.inject_mapping_config_to_config(result)
    return result
