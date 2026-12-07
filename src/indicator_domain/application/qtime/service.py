"""Q-Time report use cases."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import TypedDict

import pandas as pd

from src.indicator_domain.application.qtime.decoration_service import (
    QTimeDecisionUploadResult,
    parse_qtime_decision_upload,
)
from src.indicator_domain.application.qtime.alert_results import QTimeAlertResults
from src.indicator_domain.application.qtime.dtos import (
    QTimeQuery,
    QTimeStepOption,
    Shop,
)
from src.indicator_domain.application.qtime.ports import (
    QTimeDataPort,
    QTimeDecorationPort,
    QTimeSnapshotRefresh,
)
from src.indicator_domain.core.qtime.alerts import build_qtime_alerts
from src.indicator_domain.core.qtime.decoration import (
    apply_qtime_decoration, apply_qtime_spec_overrides, build_qtime_oos_detail, constrain_qtime_display,
)
from src.shared_kernel.data_health import (
    DataHealth, attach_data_health, get_data_health, make_data_health,
)
from src.shared_kernel.config import ConfigLoader


def get_station_report_start(as_of: date) -> date:
    return (as_of.replace(day=1) - timedelta(days=1)).replace(day=1)


class QTimeFilterOptions(TypedDict):
    step_options: tuple[QTimeStepOption, ...]


@dataclass(frozen=True)
class QTimeMonitoringResult:
    details: pd.DataFrame
    alerts: pd.DataFrame
    decoration: pd.DataFrame
    decisions: pd.DataFrame
    decoration_path: Path | None
    data_health: DataHealth = field(default_factory=lambda: make_data_health("unknown"))
    alert_publication_error: str = ""


class QTimeReportService:
    def __init__(
        self,
        data_port: QTimeDataPort,
        decoration_port: QTimeDecorationPort | None = None,
        *,
        spec_overrides: dict[str, float] | None = None,
        constrain_display: bool = False,
        alert_results: QTimeAlertResults | None = None,
    ) -> None:
        self._data_port = data_port
        self._decoration_port = decoration_port
        self._spec_overrides = dict(spec_overrides or {})
        self._constrain_display = constrain_display
        self._alert_results = alert_results

    def publish_alert_results(self, result: QTimeMonitoringResult, shop: Shop, as_of: date) -> None:
        """Publish only the full-shop projection produced by the shared cached use case."""
        if self._alert_results is not None:
            self._alert_results.publish(shop, result.details, result.alerts, result.data_health, as_of,
                                        candidates=result.decoration)

    def load_decisions(self) -> pd.DataFrame:
        return self._decoration_port.load_decisions() if self._decoration_port is not None else pd.DataFrame()

    @property
    def decoration_path(self) -> Path | None:
        """决策台账工作簿路径（只读）；未配置 decoration_port 时返回 None。"""
        if self._decoration_port is None:
            return None
        return self._decoration_port.decoration_path

    def get_filter_options(self, shop: Shop) -> QTimeFilterOptions:
        return {
            "step_options": self._data_port.list_step_options(shop),
        }

    def cache_signature(self, shop: Shop) -> tuple[object, ...]:
        signature = getattr(self._data_port, "cache_signature", lambda _shop: ())
        return (
            signature(shop), str(self.decoration_path), self._constrain_display,
            tuple(sorted(self._spec_overrides.items())), ConfigLoader.get_default_decoration_flag("qtime_oos"),
        )

    def get_report(self, query: QTimeQuery) -> pd.DataFrame:
        return self._data_port.fetch_details(query)

    def refresh_snapshots(
        self,
        *,
        as_of: date | None = None,
        full_refresh: bool = False,
        refresh_days: int | None = None,
    ) -> tuple[QTimeSnapshotRefresh, ...]:
        """Refresh all shared shop snapshots through the application boundary."""
        return tuple(
            self._data_port.refresh_snapshot(
                shop, as_of=as_of, **({"full_refresh": True} if full_refresh else {}),
                **({"refresh_days": refresh_days} if refresh_days is not None else {}),
            )
            for shop in ("ARRAY", "OLED", "TP")
        )

    def get_current_report(
        self,
        *,
        shop: Shop,
        step_descriptions: tuple[str, ...],
        products: tuple[str, ...] = (),
        as_of: date | None = None,
    ) -> pd.DataFrame:
        """Return data from the previous month's first day through `as_of`."""
        report_date = as_of or date.today()
        query = QTimeQuery(
            start_time=datetime.combine(get_station_report_start(report_date), time.min),
            end_time=datetime.combine(report_date + timedelta(days=1), time.min),
            shop=shop,
            step_descriptions=step_descriptions,
            products=products,
        )
        return self.get_report(query)

    def get_current_monitoring(
        self,
        *,
        shop: Shop,
        step_descriptions: tuple[str, ...],
        products: tuple[str, ...] = (),
        as_of: date | None = None,
        initialize_decisions: bool = True,
    ) -> QTimeMonitoringResult:
        """Build the displayed report, optionally reading decisions without adding candidates."""
        raw_details = self.get_current_report(
            shop=shop,
            step_descriptions=step_descriptions,
            products=products,
            as_of=as_of,
        )
        prepared = apply_qtime_spec_overrides(raw_details, self._spec_overrides)
        health = get_data_health(raw_details)
        initialize = getattr(self._decoration_port, 'initialize_decisions', None)
        if initialize_decisions and initialize is not None and health["status"] == "fresh":
            decisions = initialize(build_qtime_oos_detail(prepared))
        else:
            decisions = self.load_decisions()
        decorated = apply_qtime_decoration(
            prepared, decisions, default_flag=ConfigLoader.get_default_decoration_flag("qtime_oos"),
        )
        return QTimeMonitoringResult(
            details=attach_data_health(
                constrain_qtime_display(decorated.details, decorated.decoration)
                if self._constrain_display else decorated.details, health,
            ),
            alerts=attach_data_health(build_qtime_alerts(decorated.decoration), health),
            decoration=decorated.decoration,
            decisions=decisions,
            decoration_path=(
                self._decoration_port.decoration_path
                if self._decoration_port is not None
                else None
            ),
            data_health=health,
        )

    def update_decisions(self, file_bytes: bytes) -> QTimeDecisionUploadResult:
        if self._decoration_port is None:
            return QTimeDecisionUploadResult("error", "Q-Time 修饰存储未配置。")
        outcome = parse_qtime_decision_upload(file_bytes)
        if outcome.status == "error" or outcome.decisions is None:
            return outcome
        try:
            self._decoration_port.save_decisions(outcome.decisions, revision=outcome.revision)
        except ValueError as exc:
            return QTimeDecisionUploadResult("error", str(exc))
        return QTimeDecisionUploadResult(
            "success",
            "Q-Time 修饰决策已更新。",
            outcome.decisions,
        )
