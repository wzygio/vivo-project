"""Wire alert consumers to published inputs. Producers stay in their source domains."""
from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date
from functools import lru_cache, partial
from pathlib import Path
from typing import TYPE_CHECKING

from src.inline_domain.infrastructure.shared.resource_paths import (
    capability_summary_workbook_path, monitor_summary_workbook_path,
)

if TYPE_CHECKING:
    from src.alert_domain.application.shared.public_events import PublicEventQuery
    from src.alert_domain.application.matrix.warmup import MatrixPublication
    from src.alert_domain.application.matrix.ports import CellCache, MatrixSnapshot
    from src.alert_domain.core.matrix.registry import MatrixInputs
    from src.alert_domain.application.shared.ports import SelectionCache
    from src.alert_domain.application.shared.query import PublishedAlertQuery
    from src.alert_domain.infrastructure.adapters.auxiliary import WorkbookReader


def build_published_alert_query(
    *, cache: SelectionCache | None = None, workbook: WorkbookReader | None = None,
) -> PublishedAlertQuery:
    from src.alert_domain.application.shared.query import PublishedAlertQuery
    from src.alert_domain.infrastructure.adapters.published import PublishedWorkbookSource
    from src.shared_kernel.config import ConfigLoader
    from src.shared_kernel.infrastructure.indicator_cache import get_indicator_product_revision

    return PublishedAlertQuery(
        PublishedWorkbookSource(workbook), enabled_products=ConfigLoader.get_enabled_products,
        revision=get_indicator_product_revision, cache=cache,
    )


def query_alert_matrix(
    *, products: Sequence[str] | None = None, reference_date: date | None = None,
    reuse_snapshot: bool = True, snapshot: MatrixSnapshot | None = None,
    context: MatrixInputs | None = None, signature: Callable[[str, str], str] | None = None,
    revision: Callable[[str, str], str] | None = None, cache: CellCache | None = None,
) -> dict:
    """Use the same generation and cell logic in a browser session and in a batch."""
    from src.alert_domain.application.matrix.alert_matrix_service import (
        AlertMatrixContext, AlertMatrixQuery, compute_cell,
    )
    from src.alert_domain.infrastructure.matrix.alert_matrix_snapshot import DailyMatrixSnapshot
    from src.shared_kernel.config import ConfigLoader
    from src.shared_kernel.infrastructure.indicator_cache import get_indicator_product_revision

    reference = reference_date or (context.reference_date if context else date.today())
    if context is None or signature is None:
        source = build_published_alert_query()
        context = context or AlertMatrixContext(reference, alert_result_loader=source.read)
        if signature is None:
            signature = partial(source.signature, reference_date=reference)

    query = AlertMatrixQuery(
        signature=signature, revision=revision or get_indicator_product_revision,
        report_cutoff=ConfigLoader.get_report_cutoff_policy().signature,
        ttl_seconds=ConfigLoader.get_cache_ttl_seconds(),
        snapshot=snapshot if snapshot is not None else DailyMatrixSnapshot() if reuse_snapshot else None,
        cache=cache or compute_cell,
    )
    return query.read(
        products=tuple(ConfigLoader.get_enabled_products() if products is None else products),
        context=context, reuse_snapshot=reuse_snapshot,
    )


def warm_alert_matrix(
    *, snapshot: MatrixSnapshot, reference_date: date, products: Sequence[str] | None = None,
    loader: Callable[..., dict] | None = None, decision_path: Path | None = None,
) -> MatrixPublication:
    """Bind the scheduled use case. Injected queries never select a real ledger implicitly."""
    from src.alert_domain.application.matrix.warmup import publish_matrix_snapshot
    from src.shared_kernel.config import ConfigLoader
    from src.shared_kernel.infrastructure.matrix_decisions import update_matrix_decisions

    if loader is None:
        loader = query_alert_matrix
        decision_path = decision_path or ConfigLoader.get_compliance_config_path()
    return publish_matrix_snapshot(
        query=loader, snapshot=snapshot, reference_date=reference_date, products=products,
        sync_decisions=partial(update_matrix_decisions, decision_path) if decision_path else None,
    )


def build_monitor_summary_workbook_service(resource_dir: Path | None = None):
    """Assemble the abnormal-sheet historical read model."""
    workbook_path = monitor_summary_workbook_path(resource_dir)
    return _build_monitor_summary_workbook_service(str(workbook_path))


@lru_cache(maxsize=16)
def _build_monitor_summary_workbook_service(workbook_path: str):
    from src.alert_domain.application.history.summary_workbook_service import (
        MonitorSummaryWorkbookService,
    )
    from src.alert_domain.infrastructure.history.summary_workbook_store import (
        MonitorSummaryWorkbookStore,
    )

    return MonitorSummaryWorkbookService(
        MonitorSummaryWorkbookStore(Path(workbook_path))
    )


def build_oos_monitor_service():
    """Bind normalized OOS and OOC readers to a single historical summary writer."""
    from src.alert_domain.application.history.oos_monitor_service import OosMonitorService
    from src.inline_domain.composition import build_ooc_history_service, build_oos_history_service

    return OosMonitorService(
        build_oos_history_service(), ooc_reader=build_ooc_history_service(),
        summary_workbook=build_monitor_summary_workbook_service(),
    )


def build_cpk_monitor_service(resource_dir: Path | None = None):
    return _build_capability_monitor_service(resource_dir, metric="cpk")


def build_cpm_monitor_service(resource_dir: Path | None = None):
    return _build_capability_monitor_service(resource_dir, metric="cpm")


def _build_capability_monitor_service(resource_dir: Path | None, *, metric: str):
    from src.alert_domain.application.capability.cpk_workbook_service import CpkWorkbookMonitorService
    from src.alert_domain.infrastructure.capability.capability_summary_store import CapabilitySummaryStore
    from src.inline_domain.composition import build_capability_latest_reader, build_capability_weekly_source

    workbook_path = capability_summary_workbook_path(metric, resource_dir)

    return CpkWorkbookMonitorService(
        CapabilitySummaryStore(workbook_path, metric=metric),
        latest_reader=build_capability_latest_reader(metric, resource_dir, require_workbook=True),
        metric=metric,
        weekly_source=build_capability_weekly_source(),
    )


def build_live_cpk_monitor_service(source, store, *, product_resource_root: Path | None = None):
    """Explicit offline comparisons only. Historical dashboards always use saved inputs."""
    from src.alert_domain.application.capability.cpk_monitor_service import CpkMonitorService
    from src.inline_domain.application.monitor.cpk_monitor_service import CurrentCpkInputs
    from src.inline_domain.core.spc.cpk_decoration import CAPABILITY_ALERT_THRESHOLD
    from src.shared_kernel.config import ConfigLoader
    from src.shared_kernel.infrastructure.alert_input_cache import AlertInputCache

    # Offline callers can supply independent sources with the same configuration signature.
    cache = AlertInputCache(max_entries=32, ttl=ConfigLoader.get_cache_ttl_seconds())
    inputs = CurrentCpkInputs(source, product_resource_root, cached_read=cache.get)
    return CpkMonitorService(inputs, store, threshold=CAPABILITY_ALERT_THRESHOLD)


def build_public_event_query() -> PublicEventQuery:
    """Strictly read-only channel. No UI initialization, refresh, or publication."""
    from src.alert_domain.application.shared.public_events import PublicEventQuery
    from src.alert_domain.infrastructure.adapters.public_events import PublishedEventReader

    reader = PublishedEventReader()
    return PublicEventQuery(
        source_reader=reader, hidden=reader.hidden, metadata=reader,
        capability_hidden=reader.capability_hidden, sheet_membership=reader.sheet_membership,
    )
