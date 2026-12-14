"""Composition root for Inline report outbound adapters."""

from __future__ import annotations

from collections.abc import Callable
from functools import lru_cache, partial
from pathlib import Path
from typing import TYPE_CHECKING

from src.inline_domain.infrastructure.aoi_tt.aoi_tt_repository import AoiTtRepository
from src.inline_domain.infrastructure.aoi_tt.particle_size_loader import (
    load_particle_size_counts,
)
from src.inline_domain.infrastructure.aoi_tt.particle_size_ratio_loader import (
    load_particle_size_ratios,
)
from src.inline_domain.application.aoi_rs.dtos import AoiRsQueryConfig
from src.inline_domain.infrastructure.aoi_rs.snapshot_repository import AoiRsSnapshotRepository
from src.inline_domain.infrastructure.ctq.ctq_repository import CtqRepository
from src.inline_domain.infrastructure.shared.measurement_snapshot_repository import (
    InlineMeasurementSnapshotRepository,
)
from src.inline_domain.infrastructure.shared.measurement_metadata_loader import (
    InlineMeasurementMetadataRepository,
)
from src.inline_domain.infrastructure.shared.main_process_history_repository import (
    InlineMainProcessHistoryRepository,
)
from src.inline_domain.infrastructure.shared.measurement_preparation import (
    InlineMeasurementPreparationRepository,
)
from src.inline_domain.infrastructure.monitor.monitor_repository import InlineMonitorRepository
from src.inline_domain.infrastructure.monitor.scrap_repository import InlineScrapRepository
from src.inline_domain.core.shared.measurement_correction import (
    apply_spc_value_corrections,
)
from src.inline_domain.infrastructure.spc.spc_repository import SpcRepository
from src.shared_kernel.infrastructure.db_handler import DatabaseManager
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.snapshot_paths import (
    inline_measurement_directory, aoi_rs_snapshot_directory,
)
from src.inline_domain.infrastructure.shared.resource_paths import (
    monitor_summary_workbook_path, capability_summary_workbook_path,
)

if TYPE_CHECKING:
    import pandas as pd

    from src.inline_domain.application.monitor.limit_alert_query import LimitAlertQuery
    from src.inline_domain.application.ports.measurement_snapshot import MeasurementMetadataPort
    from src.inline_domain.application.shared.decoration_ports import DecorationPort


@lru_cache(maxsize=1)
def build_decoration_port() -> DecorationPort:
    """Share one stateless workbook adapter across compatibility call sites."""
    from src.inline_domain.infrastructure.shared.decoration_store import ExcelDecorationStore

    return ExcelDecorationStore()


def build_trend_alert_results(scope: str, *, reader=None):
    """Bind independent evaluation publication and file-only display reads."""
    from src.inline_domain.application.monitor.trend_alert_results import TrendAlertResults, trend_policy_signature
    from src.inline_domain.core.aoi_tt.stations import PARAM_CLASSIFICATION_SIGNATURE
    from src.inline_domain.infrastructure.monitor.trend_alert_workbook import TrendAlertWorkbook
    from src.inline_domain.infrastructure.monitor.aoi_trace_index import trace_directory

    path = ConfigLoader.get_domain_resource_path("inline_domain", f"{scope}_trend_alerts")
    policy = trend_policy_signature(ConfigLoader.get_inline_data_exclusion())
    if scope == "aoi_tt":
        policy = f"{policy}:{PARAM_CLASSIFICATION_SIGNATURE}:{ConfigLoader.get_aoi_tt_station_suffixes()!r}"
    store = TrendAlertWorkbook(path, trace_root=trace_directory(), **({"reader": reader} if reader else {}))
    return TrendAlertResults(store, scope=scope,
        ttl_seconds=ConfigLoader.get_cache_ttl_seconds(),
        policy=policy)


def query_aoi(product, domain, sheets, factories, today, reader):
    """Read the released AOI day index, without refreshing any source."""
    from src.inline_domain.application.monitor.aoi_trace import query_history
    from src.inline_domain.infrastructure.monitor.aoi_trace_index import load_day, trace_directory

    scope = domain.lower()
    publisher = build_trend_alert_results(scope, reader=reader)
    return query_history(product, scope, sheets, factories, today, publisher,
                         partial(load_day, trace_directory()),
                         release_replay=ConfigLoader.get_default_decoration_flag(f"{scope}_trend") is False)


def build_alert_decision_workbook(scope: str, kind: str):
    from src.inline_domain.infrastructure.shared.alert_decisions import AlertDecisionWorkbook
    from src.inline_domain.infrastructure.shared.oos_history_store import OosHistoryStore
    from src.inline_domain.infrastructure.shared.resource_paths import scope_decoration_path
    if kind == "trend":
        if scope not in ("aoi_rs", "aoi_tt"):
            raise ValueError("Unsupported trend scope")
        path = ConfigLoader.get_domain_resource_path("inline_domain", f"{scope}_trend_alerts")
        from src.inline_domain.infrastructure.monitor.trend_alert_workbook import TrendAlertWorkbook
        return TrendAlertWorkbook(path, indicator="rs_code" if scope == "aoi_rs" else "tt_name")
    return AlertDecisionWorkbook(scope_decoration_path(scope, kind),
                                 list(OosHistoryStore.contract_for(scope).key_columns), default=True)


def read_capability_admin_ledger(product: str, metric: str):
    from src.inline_domain.application.spc.capability_decoration_service import CpkDecorationResult
    from src.inline_domain.infrastructure.spc.capability_decoration_repository import load_capability_decoration
    import pandas as pd
    path = ConfigLoader.get_domain_resource_path("inline_domain", "spc_cpk_cpm_decoration")
    sheet = product if metric == "cpk" else f"{product}_cpm"
    frame = load_capability_decoration(path.parent, sheet, metric, workbook_path=path, raise_on_error=True)
    return CpkDecorationResult(pd.DataFrame(), frame, path, sheet)


def build_oos_history_service(resource_dir: Path | None = None):
    """Assemble the shared OOS use case at the composition boundary."""
    resolved_resources = resource_dir or ConfigLoader.get_domain_resource_dir("inline_domain")
    return _build_oos_history_service(
        str(resolved_resources),
        resource_dir is None,
    )


def build_ooc_history_service(resource_dir: Path | None = None):
    """Assemble the shared OOC use case at the composition boundary."""
    resolved_resources = resource_dir or ConfigLoader.get_domain_resource_dir("inline_domain")
    return _build_ooc_history_service(
        str(resolved_resources),
        resource_dir is None,
    )


def build_throughput_history_service(resource_dir: Path | None = None):
    """Assemble the lightweight daily-throughput history boundary."""
    project_root = ConfigLoader.get_project_root()
    snapshot_dir = (
        project_root / "data" / "inline_domain"
        if resource_dir is None
        else Path(resource_dir) / ".throughput_history"
    )
    return _build_throughput_history_service(str(snapshot_dir))


def build_monitor_summary_workbook_service(resource_dir: Path | None = None):
    """Assemble the automatic-warning Excel read model."""
    workbook_path = monitor_summary_workbook_path(resource_dir)
    return _build_monitor_summary_workbook_service(str(workbook_path))


@lru_cache(maxsize=16)
def _build_monitor_summary_workbook_service(workbook_path: str):
    from src.inline_domain.application.monitor.summary_workbook_service import (
        MonitorSummaryWorkbookService,
    )
    from src.inline_domain.infrastructure.monitor.summary_workbook_store import (
        MonitorSummaryWorkbookStore,
    )

    return MonitorSummaryWorkbookService(
        MonitorSummaryWorkbookStore(Path(workbook_path))
    )


@lru_cache(maxsize=16)
def _build_throughput_history_service(snapshot_dir: str):
    from src.inline_domain.application.shared.throughput_history_service import (
        ThroughputHistoryService,
    )
    from src.inline_domain.infrastructure.shared.throughput_history_store import (
        ThroughputHistoryStore,
    )

    return ThroughputHistoryService(ThroughputHistoryStore(Path(snapshot_dir)))


@lru_cache(maxsize=16)
def _build_ooc_history_service(
    resource_dir: str, use_configured_paths: bool
):
    from src.inline_domain.application.monitor.excel_alarm_reader import ExcelAlarmReader
    from src.inline_domain.infrastructure.monitor.excel_alarm_store import ExcelAlarmStore
    from src.inline_domain.core.shared.alert_ledger_names import OOC_WORKBOOK_NAMES
    from src.inline_domain.infrastructure.shared.resource_paths import decision_workbook_paths

    configured = decision_workbook_paths("ooc") if use_configured_paths else {}

    paths = configured or {
        scope: Path(resource_dir) / scope / name
        for scope, name in OOC_WORKBOOK_NAMES.items()
    }
    return ExcelAlarmReader(ExcelAlarmStore(paths), "ooc")


@lru_cache(maxsize=16)
def _build_oos_history_service(
    resource_dir: str, use_configured_paths: bool
):
    from src.inline_domain.application.monitor.excel_alarm_reader import ExcelAlarmReader
    from src.inline_domain.infrastructure.monitor.excel_alarm_store import ExcelAlarmStore
    from src.inline_domain.core.shared.alert_ledger_names import OOS_WORKBOOK_NAMES
    from src.inline_domain.infrastructure.shared.resource_paths import decision_workbook_paths

    configured = decision_workbook_paths("oos") if use_configured_paths else {}

    paths = configured or {
        scope: Path(resource_dir) / scope / name
        for scope, name in OOS_WORKBOOK_NAMES.items()
    }
    return ExcelAlarmReader(ExcelAlarmStore(paths), "oos")


def build_live_monitor_source(resource_dir: Path | None = None):
    from src.inline_domain.application.monitor.live_source import LiveMonitorSource
    from src.inline_domain.infrastructure.monitor.input_signature import monitor_input_signature

    resources = resource_dir or ConfigLoader.get_domain_resource_dir("inline_domain")
    summary_path = monitor_summary_workbook_path(resource_dir)

    def port_factory(scope: str, product: str):
        db = DatabaseManager()
        if scope in {"spc", "ctq"}:
            return build_spc_repository(db, product)
        if scope == "aoi_tt":
            return build_aoi_tt_repository(db, product)
        if scope == "aoi_rs":
            return build_aoi_rs_repository(db, product, require_complete_coverage=True)
        raise ValueError(f"Unsupported Inline scope: {scope}")

    return LiveMonitorSource(
        port_factory=port_factory,
        signature_provider=lambda products: monitor_input_signature(
            ConfigLoader.get_project_root(),
            Path(resources),
            products,
            excluded_paths=(summary_path,),
            include_configured_paths=resource_dir is None,
        ),
        resource_dir_provider=(lambda scope: Path(resource_dir)) if resource_dir is not None else None,
    )


def build_live_throughput_reader():
    from src.inline_domain.application.monitor.live_source import LiveThroughputReader

    return LiveThroughputReader(build_live_monitor_source())


def build_cpk_monitor_service(resource_dir: Path | None = None):
    return _build_capability_monitor_service(resource_dir, metric="cpk")


def build_cpm_monitor_service(resource_dir: Path | None = None):
    return _build_capability_monitor_service(resource_dir, metric="cpm")


def _build_capability_monitor_service(resource_dir: Path | None, *, metric: str):
    from src.inline_domain.application.monitor.cpk_workbook_service import CpkWorkbookMonitorService
    from src.inline_domain.infrastructure.monitor.capability_summary_store import CapabilitySummaryStore
    from src.inline_domain.infrastructure.monitor.capability_snapshot_source import SnapshotCapabilitySource
    from src.inline_domain.infrastructure.monitor.capability_metadata_snapshot import CapabilityMetadataSnapshot

    workbook_path = capability_summary_workbook_path(metric, resource_dir)

    return CpkWorkbookMonitorService(
        CapabilitySummaryStore(workbook_path, metric=metric),
        latest_reader=build_capability_latest_reader(metric, resource_dir, require_workbook=True),
        metric=metric,
        weekly_source=SnapshotCapabilitySource(
            inline_measurement_directory(ConfigLoader.get_project_root() / "data"),
            CapabilityMetadataSnapshot(),
        ),
    )


def build_capability_latest_reader(metric: str, resource_dir: Path | None = None, *,
                                   workbook_reader=None, strict_empty: bool = False,
                                   require_workbook: bool = False):
    """Use one configured capability workbook reader for SPC and monitoring."""
    from src.inline_domain.infrastructure.monitor.cpk_latest_excel_store import CpkLatestExcelStore
    from src.inline_domain.infrastructure.monitor.cpm_latest_excel_store import CpmLatestExcelStore

    if metric not in {"cpk", "cpm"}:
        raise ValueError(f"Unsupported capability metric: {metric}")
    reader = CpkLatestExcelStore if metric == "cpk" else CpmLatestExcelStore
    path = (Path(resource_dir) / "spc" / "spc_cpk_cpm_decoration.xlsx"
            if resource_dir is not None else ConfigLoader.get_domain_resource_path(
                "inline_domain", "spc_cpk_cpm_decoration", "spc/spc_cpk_cpm_decoration.xlsx",
            ))
    return reader(path, workbook_reader=workbook_reader, strict_empty=strict_empty,
                  require_workbook=require_workbook)


def build_capability_alert_query(metric: str, *, workbook_reader=None):
    """Bind a file-only capability query to current configured period policies."""
    from src.inline_domain.application.monitor.capability_alert_query import CapabilityAlertQuery

    return CapabilityAlertQuery(
        build_capability_latest_reader(metric, workbook_reader=workbook_reader, strict_empty=True),
        metric=metric, date_exclusion=ConfigLoader.get_inline_data_exclusion(),
        min_span_hours=ConfigLoader.get_spc_capability_alert_min_span_hours(),
    )


def build_spc_input_signature(prod_code: str) -> str:
    from src.inline_domain.infrastructure.spc.spc_repository import spc_input_signature

    return spc_input_signature(ConfigLoader.get_project_root(), prod_code)


def build_spc_sheet_membership_store():
    """Bind rebuildable SPC members to the existing domain snapshot lifecycle."""
    from src.inline_domain.infrastructure.spc.sheet_membership_store import SpcSheetMembershipJsonStore
    from src.shared_kernel.snapshot_paths import snapshot_directory

    directory = snapshot_directory(ConfigLoader.get_project_root() / "data", "inline_domain", "spc")
    return SpcSheetMembershipJsonStore(directory / "sheet_membership")


def build_spc_sheet_membership_policy_signature(product: str | None = None) -> str:
    """Invalidate published member projections when membership policies change."""
    import hashlib
    import json
    from src.inline_domain.core.aoi_tt.stations import PARAM_CLASSIFICATION_SIGNATURE
    from src.inline_domain.core.spc.spc_calculator import SPC_WEEKLY_POINT_POLICY
    from src.inline_domain.application.spc.sheet_membership import MEMBERSHIP_POLICY
    from src.inline_domain.infrastructure.shared.outlier_filter_rules import OUTLIER_FILTER_POLICY

    rules = ConfigLoader.get_domain_resource_path("inline_domain", "spc_outlier_filters")
    stat = rules.stat()
    # Excel and the read-only API can see different sizes for the same
    # enterprise-protected workbook. Its modification time survives both views.
    components = (
        MEMBERSHIP_POLICY, SPC_WEEKLY_POINT_POLICY, PARAM_CLASSIFICATION_SIGNATURE, OUTLIER_FILTER_POLICY,
        ConfigLoader.get_aoi_tt_station_suffixes(),
        repr(ConfigLoader.get_data_forward_policy()),
        repr(ConfigLoader.get_inline_data_exclusion()),
        ConfigLoader.get_spc_decoration_param_exemptions(),
        str(rules.resolve()), stat.st_mtime_ns,
    )
    if product == "Z622":
        from src.inline_domain.infrastructure.spc.spc_repository import Z622_ANALYSIS_POLICY, Z622_SOURCE_POLICY

        components += (Z622_SOURCE_POLICY, Z622_ANALYSIS_POLICY, ConfigLoader.get_z622_pds_lot_ids())
    return hashlib.sha256(json.dumps(components, ensure_ascii=False).encode("utf-8")).hexdigest()


def build_spc_sheet_membership_query(product: str):
    """Read published By Sheet membership; never construct a producer or DB."""
    from src.inline_domain.application.spc.sheet_membership import SpcSheetMembershipQuery

    return SpcSheetMembershipQuery(
        build_spc_sheet_membership_store(),
        policy_signature=None,
    )


def build_spc_sheet_membership_coverage(product: str):
    """Read proven raw-source coverage on the display axis after report loading.

    A requested report window is not evidence that a fallback snapshot contains
    the entire week. The raw manifest binds its coverage to exact Parquet bytes.
    """
    from src.shared_kernel.snapshot_paths import snapshot_component

    component = snapshot_component(product)

    def coverage():
        from src.inline_domain.infrastructure.shared.measurement_snapshot_repository import measurement_snapshot_coverage

        path = inline_measurement_directory(ConfigLoader.get_project_root() / "data") / (
            f"inline_measurements_{component}.parquet")
        if component == "Z622":
            from src.inline_domain.infrastructure.spc.spc_repository import read_z622_snapshot_metadata

            if read_z622_snapshot_metadata(path) is None:
                raise ValueError("SPC source coverage unavailable")
        bound = measurement_snapshot_coverage(path, ConfigLoader.get_data_forward_policy())
        if bound is None:
            raise ValueError("SPC source coverage unavailable")
        return bound

    return coverage


def build_raw_measurement_repository(
    db_manager: DatabaseManager,
    prod_code: str,
) -> InlineMeasurementSnapshotRepository:
    if prod_code == "Z622":
        from src.inline_domain.infrastructure.spc.spc_repository import build_z622_measurement_repository

        return build_z622_measurement_repository(db_manager)
    return InlineMeasurementSnapshotRepository(
        snapshot_dir=inline_measurement_directory(ConfigLoader.get_project_root() / "data"),
        db_manager=db_manager,
        measurement_corrector=apply_spc_value_corrections,
    )


def _build_measurement_metadata_repository(
    db_manager: DatabaseManager, prod_code: str,
) -> MeasurementMetadataPort:
    if prod_code == "Z622":
        from src.inline_domain.infrastructure.spc.spc_repository import build_z622_metadata_repository

        return build_z622_metadata_repository(db_manager)
    return InlineMeasurementMetadataRepository(db_manager)


def build_measurement_preparation_repository(
    db_manager: DatabaseManager,
    prod_code: str,
) -> InlineMeasurementPreparationRepository:
    return InlineMeasurementPreparationRepository(
        raw_measurements=build_raw_measurement_repository(db_manager, prod_code),
        metadata=_build_measurement_metadata_repository(db_manager, prod_code),
        main_process_history=InlineMainProcessHistoryRepository(db_manager),
    )


def build_spc_repository(db_manager: DatabaseManager, prod_code: str) -> SpcRepository:
    return SpcRepository(build_measurement_preparation_repository(db_manager, prod_code))


def build_monitor_repository(
    db_manager: DatabaseManager,
    prod_code: str,
) -> InlineMonitorRepository:
    return InlineMonitorRepository(
        build_spc_repository(db_manager, prod_code),
        InlineScrapRepository(),
    )


def build_ctq_repository(db_manager: DatabaseManager, prod_code: str) -> CtqRepository:
    return CtqRepository(build_spc_repository(db_manager, prod_code))


def build_aoi_tt_repository(db_manager: DatabaseManager, prod_code: str) -> AoiTtRepository:
    return AoiTtRepository(
        raw_measurements=build_raw_measurement_repository(db_manager, prod_code),
        metadata=_build_measurement_metadata_repository(db_manager, prod_code),
        particle_size_loader=partial(load_particle_size_counts, db_manager),
        particle_size_ratio_loader=partial(
            load_particle_size_ratios,
            ConfigLoader.get_aoi_tt_particle_size_ratio_spec_path(),
        ),
    )


def build_aoi_rs_repository(
    db_manager: DatabaseManager,
    prod_code: str,
    *,
    require_complete_coverage: bool = False,
) -> AoiRsSnapshotRepository:
    return AoiRsSnapshotRepository(
        snapshot_dir=aoi_rs_snapshot_directory(ConfigLoader.get_project_root() / "data"),
        db_manager=db_manager,
        require_complete_coverage=require_complete_coverage,
    )


def build_aoi_rs_monitor_service():
    """Independent period aggregates; no raw L1 snapshots or shared alarm writes."""
    from src.inline_domain.application.monitor.aoi_rs_monitor_service import AoiRsMonitorService
    from src.inline_domain.infrastructure.monitor.aoi_rs_monitor_source import AoiRsMonitorSource
    from src.inline_domain.infrastructure.monitor.aoi_rs_period_store import AoiRsPeriodStore

    return AoiRsMonitorService(
        AoiRsMonitorSource(DatabaseManager),
        AoiRsPeriodStore(ConfigLoader.get_domain_resource_path("inline_domain", "aoi_rs_monitor_history")),
        enabled_products=ConfigLoader.get_enabled_products(),
        ttl_seconds=ConfigLoader.get_cache_ttl_seconds(),
        cutoff=ConfigLoader.get_report_cutoff_policy().latest_day_time,
    )


def refresh_aoi_rs_snapshots(
    db_manager: DatabaseManager,
    prod_code: str,
    end_date: str,
    *,
    refresh_days: int | None = None,
) -> bool:
    repository = build_aoi_rs_repository(db_manager, prod_code)
    query = AoiRsQueryConfig(
        prod_code=prod_code,
        start_date=end_date,
        end_date=end_date,
    )
    if refresh_days is None:
        return repository.refresh(query)
    return repository.refresh(query, refresh_days=refresh_days)


def refresh_raw_measurements(
    db_manager: DatabaseManager,
    prod_code: str,
    end_date: str,
    *,
    refresh_days: int | None = None,
) -> bool:
    """页头「刷新数据」L1 handler：仅在真实从数据库刷新成功时返回 True。

    空数据窗口（数据库正常返回空）算成功；数据库失败降级旧快照时返回 False，
    让上层保留 revision 与 L2 缓存（PRD 11.1）。
    """
    result = build_raw_measurement_repository(db_manager, prod_code).refresh_measurements(
        prod_code=prod_code,
        end_date=end_date,
        **({"refresh_days": refresh_days} if refresh_days is not None else {}),
    )
    return result.refreshed_from_db


def read_published_inline_alerts(product, scope, event, reference, *, workbook_reader,
                                start_date=None, end_date=None):
    """Read an inspection selection, applying the current release ledger and request window."""
    import pandas as pd
    from src.inline_domain.application.monitor.published_alert_rows import read_published_rows
    from src.inline_domain.infrastructure.monitor.published_alert_rows import publication_path, release_controls
    from src.inline_domain.infrastructure.shared.resource_paths import scope_decoration_path

    workbook = (ConfigLoader.get_domain_resource_path("inline_domain", "spc_cpk_cpm_decoration")
                if event in ("CPK", "CPM") else scope_decoration_path(scope, event))
    stat = workbook.stat()
    sheets = workbook_reader(str(workbook.resolve()), stat.st_mtime_ns, stat.st_size)
    sheet = f"{product}_cpm" if event == "CPM" else product
    if sheet not in sheets:
        return pd.DataFrame(columns=["flag"])
    keys, controls = release_controls(sheets, product, scope, event)
    if controls.empty:
        return pd.DataFrame(columns=["flag"])
    rows = pd.read_parquet(publication_path(product, scope, event))
    return read_published_rows(rows, keys, controls, scope=scope, product=product, event=event,
                               reference=reference, start_date=start_date, end_date=end_date)


def build_limit_alert_query(
    scope: str,
    event_type: str = "OOS",
    *,
    workbook_reader: Callable[[str, int, int], dict[str, pd.DataFrame]] | None = None,
    strict_empty: bool = False,
) -> LimitAlertQuery:
    """Assemble a published-only query; an injected reader bypasses UI caching."""
    from src.inline_domain.application.monitor.excel_alarm_reader import ExcelAlarmReader
    from src.inline_domain.application.monitor.limit_alert_query import LimitAlertQuery
    from src.inline_domain.infrastructure.monitor.excel_alarm_store import ExcelAlarmStore
    from src.inline_domain.infrastructure.shared.resource_paths import scope_decoration_path

    scope = scope.strip().lower()
    event_type = event_type.strip().upper()
    if scope not in {"spc", "ctq", "aoi_tt", "aoi_rs"} or event_type not in {"OOS", "OOC"}:
        raise ValueError("Unsupported Inline published alert query")
    reader = ExcelAlarmReader(
        ExcelAlarmStore(
            {scope: scope_decoration_path(scope, event_type.lower())},
            workbook_reader=workbook_reader,
        ),
        event_type,
        strict_empty=strict_empty,
    )
    return LimitAlertQuery(
        reader,
        excluded_param_name_contains=(
            ConfigLoader.get_spc_sheet_oos_alert_param_exclusions() if scope == "spc" else ()
        ),
    )
