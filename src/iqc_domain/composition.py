"""Bind the IQC use case to the shared database lifecycle."""

from src.iqc_domain.application.eva_materials.evaporation import EvaporationReportService
from src.iqc_domain.infrastructure.eva_materials.evaporation_repository import EvaporationRepository
from src.iqc_domain.infrastructure.eva_materials.alert_workbook import EvaporationAlertWorkbook
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.db_handler import DatabaseManager
from src.iqc_domain.application.lifetime.lifetime import LifetimeReportService
from src.iqc_domain.infrastructure.lifetime.lifetime_repository import LifetimeRepository
from src.iqc_domain.infrastructure.lifetime.m3_database import get_m3_engine
from src.iqc_domain.infrastructure.lifetime.workbooks import LifetimeAlertWorkbook, read_lifetime_specs


def build_evaporation_service(
    *, enabled_products: tuple[str, ...] | None = None,
    work_order_types: tuple[str, ...] | None = None,
) -> EvaporationReportService:
    return EvaporationReportService(EvaporationRepository(
        DatabaseManager(), ConfigLoader.get_data_forward_policy(),
        ConfigLoader.get_report_cutoff_policy(),
        tuple(ConfigLoader.get_work_order_types()) if work_order_types is None else work_order_types,
    ), enabled_products=(
        tuple(ConfigLoader.get_enabled_products(strict=True)) if enabled_products is None else enabled_products
    ))


def build_lifetime_service(
    *, enabled_products: tuple[str, ...] | None = None,
) -> LifetimeReportService:
    return LifetimeReportService(
        LifetimeRepository(get_m3_engine()),
        sample_numberer=build_lifetime_alert_store().sample_numbers,
        enabled_products=(tuple(ConfigLoader.get_enabled_products(strict=True))
                          if enabled_products is None else enabled_products),
    )


def build_evaporation_alert_store() -> EvaporationAlertWorkbook:
    return EvaporationAlertWorkbook(ConfigLoader.get_domain_resource_path(
        'iqc_domain', 'evaporation_alerts', 'eva_materials/evaporation_alerts.xlsx',
    ))


def load_lifetime_specs() -> dict[tuple[str, str], float]:
    return read_lifetime_specs(ConfigLoader.get_domain_resource_path('iqc_domain', 'lifetime_specs'))


def build_lifetime_alert_store() -> LifetimeAlertWorkbook:
    return LifetimeAlertWorkbook(ConfigLoader.get_domain_resource_path('iqc_domain', 'lifetime_alerts'))


def query_iqc(product, kind, sheets, reader):
    """Only the existing public ledger and a verified offline join can supply matches."""
    from src.iqc_domain.core.trace.evidence import correlate
    from src.iqc_domain.infrastructure.trace.index import index_path, public_alerts, read_index

    try:
        index = read_index(index_path(product), product)
    except FileNotFoundError:
        return dict(status='partial', reason='no_batch_evidence', matches=[])
    rows, windows = public_alerts(product, kind, reader)
    return dict(correlate(index, kind, sheets, rows), windows=windows)
