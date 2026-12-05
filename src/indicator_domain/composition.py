"""Composition root for indicator-domain outbound adapters."""

from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from src.indicator_domain.application.qtime.alert_results import QTimeAlertResults
    from src.indicator_domain.application.point_test.service import PointTestReportService

from src.indicator_domain.application.ijp.service import IjpReportService
from src.indicator_domain.application.ijp.settings import IjpSettings
from src.indicator_domain.application.ijp_hole.service import IjpHoleReportService
from src.indicator_domain.infrastructure.ijp_hole.repository import IjpHoleRepository
from src.indicator_domain.application.qtime.service import QTimeReportService
from src.indicator_domain.application.qtime.chamber_service import ChamberQTimeService
from src.indicator_domain.application.qtime.chamber_settings import ChamberDecorationSettings
from src.indicator_domain.infrastructure.qtime.chamber_database import DatabaseChamberQTimeRepository
from src.indicator_domain.infrastructure.ijp.repository import IjpRepository
from src.indicator_domain.infrastructure.ijp.alert_workbook import IjpAlertWorkbook
from src.indicator_domain.infrastructure.qtime.alert_workbook import QTimeAlertWorkbook
from src.indicator_domain.infrastructure.qtime.decoration_repository import QTimeDecorationRepository
from src.indicator_domain.infrastructure.qtime.repository import OUTPUT_POLICY_VERSION, QTimeRepository
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.db_handler import DatabaseManager


def build_qtime_repository(db_manager: DatabaseManager) -> QTimeRepository:
    from src.indicator_domain.infrastructure.qtime.array_transfer_source import ArrayTransferQTimeSource

    return QTimeRepository(
        db_manager,
        snapshot_dir=(
            ConfigLoader.get_project_root() / "data" / "indicator_domain" / "qtime"
        ),
        snapshot_ttl_hours=ConfigLoader.get_snapshot_ttl_hours(),
        supplemental_source=ArrayTransferQTimeSource(
            db_manager.engine, enabled_products=tuple(ConfigLoader.get_enabled_products()),
        ),
    )


def build_qtime_service(db_manager: DatabaseManager) -> QTimeReportService:
    settings = ConfigLoader.load_domain_config("indicator_domain", "qtime").get("qtime", {})
    publications = build_qtime_alert_results()
    workbook = publications.store
    if not isinstance(workbook, QTimeAlertWorkbook):
        raise TypeError("Q-Time history requires its configured workbook")
    decisions = (QTimeDecorationRepository(workbook.legacy_decision_path)
                 if workbook.legacy_decision_path is not None and workbook.uses_legacy_layout() else workbook)
    return QTimeReportService(
        build_qtime_repository(db_manager),
        decisions,
        spec_overrides=settings.get("spec_overrides", {}),
        constrain_display=settings.get("constrain_display", False),
        alert_results=publications,
    )


def build_qtime_alert_results(*, workbook_reader=None) -> "QTimeAlertResults":
    """Saved-result consumer and producer; constructing it never touches a database."""
    import hashlib
    from src.indicator_domain.application.qtime.alert_results import QTimeAlertResults
    kwargs = {"workbook_reader": workbook_reader} if workbook_reader is not None else {}
    legacy_path = ConfigLoader.get_domain_resource_path("indicator_domain", "qtime_oos_decoration",
                                                        "qtime_oos_decoration.xlsx")
    workbook = QTimeAlertWorkbook(ConfigLoader.get_domain_resource_path("indicator_domain", "qtime_alerts"),
                                  legacy_decision_path=legacy_path, **kwargs)
    legacy = QTimeDecorationRepository(legacy_path, **kwargs) if workbook.uses_legacy_layout() else None

    def policy_signature(*extra) -> str:
        settings = (
            "qtime-published-v1", OUTPUT_POLICY_VERSION,
            ConfigLoader.get_indicator_data_exclusion(),
            ConfigLoader.get_data_forward_policy().signature,
            ConfigLoader.get_report_cutoff_policy().signature,
            ConfigLoader.load_domain_config("indicator_domain", "qtime").get("qtime", {}),
            *extra,
        )
        return hashlib.sha256(repr(settings).encode()).hexdigest()

    return QTimeAlertResults(
        workbook,
        ttl_seconds=ConfigLoader.get_cache_ttl_seconds,
        policy_signature=policy_signature,
        decisions_provider=legacy.load_decisions if legacy else None,
        decision_signature=_qtime_decision_signature if legacy else workbook.source_signature,
        legacy_policy_matches=(lambda digest: any(
            digest == policy_signature(version) for version in
            (None, _qtime_decision_signature(), legacy.legacy_file_version())
        )) if legacy else None,
    )


def _qtime_decision_signature() -> tuple[int, int] | None:
    from src.indicator_domain.application.qtime.cached_monitoring import get_qtime_decision_file_stat
    return get_qtime_decision_file_stat(ConfigLoader.get_domain_resource_path(
        "indicator_domain", "qtime_oos_decoration", "qtime_oos_decoration.xlsx",
    ))


def read_qtime_alert_result(product: str, reference_date: date, **selection) -> dict:
    results = build_qtime_alert_results()
    results.store.ensure_tables()
    return results.read(product, reference_date, **selection)


def qtime_alert_result_signature(product: str, reference_date: date, **selection) -> str:
    results = build_qtime_alert_results()
    results.store.ensure_tables()
    return results.source_signature(product, reference_date, **selection)


def build_chamber_qtime_service(db_manager: DatabaseManager) -> ChamberQTimeService:
    settings = ConfigLoader.load_domain_config('indicator_domain', 'qtime')['qtime']
    return ChamberQTimeService(
        DatabaseChamberQTimeRepository(db_manager, target_seconds=settings['chamber_target_seconds']),
        enabled_products=tuple(ConfigLoader.get_enabled_products()),
        target_seconds=settings['chamber_target_seconds'],
        cache_namespace='qtime-chamber-production',
        decoration_settings=ChamberDecorationSettings.model_validate(
            settings.get('chamber_point_decoration', {}),
        ),
    )


def build_ijp_repository(db_manager: DatabaseManager) -> IjpRepository:
    return IjpRepository(db_manager)


def build_ijp_service(db_manager: DatabaseManager) -> IjpReportService:
    return IjpReportService(
        build_ijp_repository(db_manager),
        enabled_product_codes=tuple(ConfigLoader.get_enabled_products()),
        work_order_types=tuple(ConfigLoader.get_work_order_types()),
        settings=IjpSettings.model_validate(
            ConfigLoader.load_domain_config("indicator_domain", "ijp").get("ijp", {})
        ),
        alert_store=build_ijp_alert_store(),
    )


def build_ijp_hole_service(db_manager: DatabaseManager) -> IjpHoleReportService:
    return IjpHoleReportService(
        IjpHoleRepository(db_manager),
        enabled_products=tuple(ConfigLoader.get_enabled_products()),
        work_order_types=tuple(ConfigLoader.get_work_order_types()),
        alert_store=build_ijp_alert_store(),
    )


def build_ijp_alert_store() -> IjpAlertWorkbook:
    return IjpAlertWorkbook(ConfigLoader.get_domain_resource_path(
        'indicator_domain', 'ijp_alerts', 'ijp/ijp_alerts.xlsx',
    ))


def build_point_test_service(
    path: str | Path | None = None, *, work_order_types: tuple[str, ...] | None = None,
) -> "PointTestReportService":
    """File-only composition; a directly supplied path remains caller-owned."""
    from src.indicator_domain.application.point_test.service import PointTestReportService
    from src.indicator_domain.infrastructure.point_test.workbook import PointTestWorkbook

    source_path = path if path is not None else ConfigLoader.get_domain_resource_path(
        "indicator_domain", "point_test_workbook",
    )
    orders = tuple(ConfigLoader.get_work_order_types()) if work_order_types is None else work_order_types
    return PointTestReportService(PointTestWorkbook(source_path), work_order_types=orders)
