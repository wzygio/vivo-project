import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd
import streamlit as st

from src.inline_domain.core.aoi_tt.stations import (
    PARAM_CLASSIFICATION_SIGNATURE,
)
from src.inline_domain.core.spc.spc_calculator import (
    PERIOD_SIGMA_SOURCE_POINT_VALUE,
    SPC_WEEKLY_POINT_POLICY,
    build_period_capability_report,
    normalize_period_sigma_source,
)
from src.inline_domain.core.shared.sheet_oos_alerts import previous_iso_week_range
from src.inline_domain.application.shared.sheet_oos_decoration_service import (
    SheetOosDecorationResult,
)
from src.inline_domain.application.shared.decoration_ports import (
    SheetOosDecorationReadError,
)
from src.inline_domain.application.spc.capability_decoration_service import (
    CpkDecorationResult,
    prepare_capability_decoration,
)
from src.inline_domain.core.spc.cpk_decoration import (
    resolve_capability_decoration_sheet,
)
from src.inline_domain.application.shared.decorated_features import (
    fetch_decorated_features,
)
from src.inline_domain.application.shared.decorated_data import (
    resolve_product_resource_dir,
)
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.core.shared.date_exclusion import InlineDateExclusion
from src.inline_domain.core.spc.spc_point_decoration import (
    SPC_POINT_DECORATION_SIGNATURE,
    SpcPointDecorationPolicy,
)
from src.inline_domain.application.spc.dtos import SpcQueryConfig
from src.inline_domain.application.spc.sheet_membership import (
    MEMBERSHIP_POLICY,
    SpcSheetMembershipStore,
    publish_spc_sheet_memberships,
)
from src.inline_domain.application.shared.decoration_defaults import (
    get_capability_decoration_signature,
)

if TYPE_CHECKING:
    from src.inline_domain.application.spc.ports import SpcDataPort

logger = logging.getLogger(__name__)


class SpcReportBuildError(RuntimeError):
    """Raised when an SPC report cannot be built safely."""


class SpcDecorationFileError(SpcReportBuildError):
    """Raised when the SPC decoration workbook cannot be read safely."""


def _verified_membership_window(query: SpcQueryConfig, coverage: Callable | None, *,
                                source_coverage: dict | None = None,
                                require_native: bool = False) -> tuple[date, date]:
    """Use coverage carried by the prepared batch; current metadata may only narrow it."""
    try:
        def bounds(value):
            if isinstance(value, dict):
                generation = value.get("source_generation")
                if not isinstance(generation, str) or not generation:
                    raise ValueError("Source generation unavailable")
                return pd.Timestamp(value["start_date"]).date(), pd.Timestamp(value["end_date"]).date(), generation
            first, last = value
            return pd.Timestamp(first).date(), pd.Timestamp(last).date(), None

        observed = bounds(coverage()) if coverage is not None else None
        if source_coverage is not None:
            covered_start, covered_end, generation = bounds(source_coverage)
            if observed is not None:
                if observed[2] is not None and observed[2] != generation:
                    raise ValueError("Prepared source generation changed")
                covered_start, covered_end = max(covered_start, observed[0]), min(covered_end, observed[1])
        elif require_native:
            raise ValueError("Prepared source coverage unavailable")
        elif observed is not None:
            covered_start, covered_end, _ = observed
        else:
            raise ValueError("Source coverage unavailable")
        start = max(pd.Timestamp(query.start_date).date(), pd.Timestamp(covered_start).date())
        end = min(pd.Timestamp(query.end_date).date(), pd.Timestamp(covered_end).date())
        required_start, required_end = previous_iso_week_range(pd.Timestamp(query.end_date))
        required_last = (required_end - pd.Timedelta(days=1)).date()
        if start > required_start.date() or end < required_last:
            raise ValueError("Source coverage does not contain the previous complete week")
        return start, end
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise SpcReportBuildError("SPC Sheet membership source coverage unavailable.") from exc


def exclude_cpm_cpk_parameters(
    dataframe: pd.DataFrame,
    exempt_param_name_contains: Iterable[str],
) -> pd.DataFrame:
    """Exclude business-rule parameters from CPM/CPK inputs without affecting chart data."""
    if dataframe.empty or "param_name" not in dataframe.columns:
        return dataframe.copy()

    parameter_names = dataframe["param_name"].astype(str)
    is_excluded_parameter = pd.Series(False, index=dataframe.index)
    for configured_value in exempt_param_name_contains:
        token = str(configured_value).strip()
        if token:
            is_excluded_parameter |= parameter_names.str.contains(token, case=False, regex=False)
    return dataframe.loc[~is_excluded_parameter].copy()


def resolve_period_capability_end_date(sheet_features_df: pd.DataFrame, query_end_date: object) -> date | None:
    """Resolve the M/W/D capability window end date from the latest available Sheet."""
    query_end_ts = pd.to_datetime(query_end_date, errors="coerce")
    if pd.isna(query_end_ts):
        return None

    if not sheet_features_df.empty and "sheet_start_time" in sheet_features_df.columns:
        latest_sheet_ts = pd.to_datetime(sheet_features_df["sheet_start_time"], errors="coerce").max()
        if pd.notna(latest_sheet_ts):
            return min(latest_sheet_ts.date(), query_end_ts.date())

    return query_end_ts.date()


@dataclass
class SpcReportViewModel:
    """CPM/CPK distribution report view model."""

    period_capability_df: pd.DataFrame
    sheet_features_df: pd.DataFrame
    raw_measurements_df: pd.DataFrame
    indicators_df: pd.DataFrame
    sheet_oos_decoration_result: SheetOosDecorationResult | None = None
    cpk_decoration_result: CpkDecorationResult | None = None
    cpm_decoration_result: CpkDecorationResult | None = None

    @property
    def lot_cpm_df(self) -> pd.DataFrame:
        """Backward-compatible alias for older page code."""
        return self.period_capability_df

    @property
    def sheet_measurements_df(self) -> pd.DataFrame:
        """Backward-compatible alias for older page code."""
        return self.sheet_features_df


class SpcReportService:
    """Application service for SPC-only Lot-level CPM reporting."""

    @staticmethod
    def _empty_payload(source_coverage: dict | None = None) -> dict[str, object]:
        return {
            "period_capability_df": pd.DataFrame(),
            "sheet_features_df": pd.DataFrame(),
            "raw_measurements_df": pd.DataFrame(),
            "indicators_df": pd.DataFrame(),
            "sheet_oos_decoration": None,
            "cpk_decoration": None,
            "cpm_decoration": None,
            "spc_source_coverage": source_coverage,
        }

    @staticmethod
    def _view_model_from_payload(payload: dict[str, object]) -> SpcReportViewModel:
        period_capability_df = payload.get("period_capability_df")
        sheet_features_df = payload.get("sheet_features_df")
        raw_measurements_df = payload.get("raw_measurements_df")
        indicators_df = payload.get("indicators_df")
        decoration_payload = payload.get("sheet_oos_decoration")

        period_capability_df = (
            period_capability_df if isinstance(period_capability_df, pd.DataFrame) else pd.DataFrame()
        )
        sheet_features_df = sheet_features_df if isinstance(sheet_features_df, pd.DataFrame) else pd.DataFrame()
        raw_measurements_df = (
            raw_measurements_df if isinstance(raw_measurements_df, pd.DataFrame) else pd.DataFrame()
        )
        indicators_df = indicators_df if isinstance(indicators_df, pd.DataFrame) else pd.DataFrame()

        decoration_result = None
        if isinstance(decoration_payload, dict):
            decoration_df = decoration_payload.get("decoration_df")
            decision_df = decoration_payload.get("decision_df")
            decoration_result = SheetOosDecorationResult(
                raw_measurements_df=raw_measurements_df,
                decoration_df=decoration_df if isinstance(decoration_df, pd.DataFrame) else pd.DataFrame(),
                decoration_path=Path(str(decoration_payload.get("decoration_path", ""))),
                decoration_sheet=str(decoration_payload.get("decoration_sheet", "Sheet1")),
                decision_sheet=str(decoration_payload.get("decision_sheet", "")),
                decision_df=decision_df if isinstance(decision_df, pd.DataFrame) else None,
                refresh_reason=str(decoration_payload.get("refresh_reason", "")),
            )

        def _build_capability_decoration_result(
            capability_payload: object,
        ) -> CpkDecorationResult | None:
            if not isinstance(capability_payload, dict):
                return None
            capability_decoration_df = capability_payload.get("decoration_df")
            return CpkDecorationResult(
                period_capability_df=period_capability_df,
                decoration_df=capability_decoration_df
                if isinstance(capability_decoration_df, pd.DataFrame)
                else pd.DataFrame(),
                decoration_path=Path(str(capability_payload.get("decoration_path", ""))),
                decoration_sheet=str(capability_payload.get("decoration_sheet", "Sheet1")),
            )

        cpk_decoration_result = _build_capability_decoration_result(payload.get("cpk_decoration"))
        cpm_decoration_result = _build_capability_decoration_result(payload.get("cpm_decoration"))

        return SpcReportViewModel(
            period_capability_df=period_capability_df,
            sheet_features_df=sheet_features_df,
            raw_measurements_df=raw_measurements_df,
            indicators_df=indicators_df,
            sheet_oos_decoration_result=decoration_result,
            cpk_decoration_result=cpk_decoration_result,
            cpm_decoration_result=cpm_decoration_result,
        )

    @staticmethod
    @st.cache_data(
        show_spinner=False,
        max_entries=16,
        ttl=ConfigLoader.get_cache_ttl_seconds(),
    )
    def fetch_spc_report_payload(
        _data_port: "SpcDataPort",
        query_config_json: str,
        snapshot_signature: str = "",
        period_sigma_source: str = "",
        product_revision: str = "",
        decision_signature: str = "",
        capability_exempt_param_name_contains: tuple[str, ...] = (),
        capability_decoration_signature: tuple[object, ...] = (0, 0),
        date_exclusion: InlineDateExclusion | None = None,
        spc_point_policy: SpcPointDecorationPolicy | None = None,
        spc_decoration_exemptions: tuple[str, ...] | None = None,
        _sheet_membership_coverage: Callable[[], tuple[date, date]] | None = None,
        _require_native_sheet_membership_coverage: bool = False,
        *,
        current_iso_monday: date,
    ) -> dict[str, object]:
        """Cache native CPK and midpoint-based CPM (Cp / (1 + abs(Ca))) payloads.

        SPC point inputs use traditional OOS clipping followed by the central-band pass.
        max_entries=16：缓存为进程级共享，可覆盖已启用产品及短期 revision；
        TTL 由 config/global.yaml 的 application.cache_ttl_hours 统一配置：
        跨日日期窗口变化与"刷新缓存"换 key 产生的孤儿条目由 TTL 兜底回收，内存有界。
        product_revision/decision_signature 进入缓存 key 并透传到共享管线门控；
        capability_exempt_param_name_contains 同样进入缓存 key，避免配置变更复用旧结果。
        """
        try:
            query_config = SpcQueryConfig.model_validate_json(query_config_json)
            query_config.data_type_filter = "SPC"
        except Exception as e:
            logger.error("[CPM] query config parse failed: %s", e, exc_info=True)
            raise SpcReportBuildError("SPC query config is invalid.") from e

        try:
            chart_week_start, _ = previous_iso_week_range(pd.Timestamp(query_config.end_date))
            previous_week_start, previous_week_end = previous_iso_week_range(current_iso_monday)
            # Historical points feed the overview; only recent points need Sheet features.
            features_payload = fetch_decorated_features(
                _features_source=_data_port,
                prod_code=query_config.prod_code,
                scope="spc",
                start_date=query_config.start_date,
                end_date=query_config.end_date,
                snapshot_signature=snapshot_signature,
                product_revision=product_revision,
                decision_signature=decision_signature,
                sheet_features_start_date=chart_week_start.strftime("%Y-%m-%d"),
                date_exclusion=date_exclusion,
                spc_point_policy=spc_point_policy,
                spc_decoration_exemptions=spc_decoration_exemptions,
                point_decoration_signature=SPC_POINT_DECORATION_SIGNATURE,
            )
            covered_start = pd.Timestamp(query_config.start_date).date()
            covered_end = pd.Timestamp(query_config.end_date).date()
            source_coverage = features_payload.get("spc_source_coverage")
            if _sheet_membership_coverage is not None or _require_native_sheet_membership_coverage:
                # Verify after the source load (it may establish coverage), but
                # before capability publication can replace a saved metric.
                covered_start, covered_end = _verified_membership_window(query_config, _sheet_membership_coverage,
                    source_coverage=source_coverage,
                    require_native=_require_native_sheet_membership_coverage)
            elif source_coverage is not None:
                covered_start = max(covered_start, pd.Timestamp(source_coverage["start_date"]).date())
                covered_end = min(covered_end, pd.Timestamp(source_coverage["end_date"]).date())
            if features_payload["raw_measurements_df"].empty or features_payload["spec_empty"]:
                return SpcReportService._empty_payload(features_payload.get("spc_source_coverage"))

            measurements_df = features_payload["raw_measurements_df"]
            sheet_features_df = features_payload["sheet_features_df"]

            capability_sheet_features_df = exclude_cpm_cpk_parameters(
                sheet_features_df,
                capability_exempt_param_name_contains,
            )
            point_times = pd.to_datetime(measurements_df["sheet_start_time"], errors="coerce")
            capability_measurements_df = exclude_cpm_cpk_parameters(
                measurements_df.loc[point_times.ge(previous_week_start) & point_times.lt(previous_week_end)],
                capability_exempt_param_name_contains,
            )
            covers_capability_week = (
                covered_start <= previous_week_start.date()
                and covered_end >= (previous_week_end - pd.Timedelta(days=1)).date()
            )
            if capability_sheet_features_df.empty or not covers_capability_week:
                period_capability_df = pd.DataFrame()
            else:
                resolved_period_sigma_source = normalize_period_sigma_source(
                    period_sigma_source or ConfigLoader.get_spc_period_sigma_source()
                )
                # CPK 仅基于修饰后的点位/特征计算，不再保留真实值口径
                period_capability_df = build_period_capability_report(
                    sheet_features=capability_sheet_features_df,
                    end_date=current_iso_monday,
                    raw_measurements=capability_measurements_df,
                    sigma_source=resolved_period_sigma_source,
                    previous_week_only=True,
                )
            product_resource_dir = resolve_product_resource_dir(query_config.prod_code)
            cpk_decoration_result = prepare_capability_decoration(
                period_capability_df=period_capability_df,
                product_dir=product_resource_dir,
                workbook_path=ConfigLoader.get_domain_resource_path("inline_domain", "spc_cpk_cpm_decoration", "spc_cpk_cpm_decoration.xlsx"),
                sheet_name=resolve_capability_decoration_sheet(query_config.prod_code, "cpk"),
                persist_files=covers_capability_week,
                metric="cpk",
                strict_persistence=True,
                reference_date=current_iso_monday,
                **({"spc_decoration_exemptions": spc_decoration_exemptions}
                   if spc_decoration_exemptions is not None else {}),
            )
            period_capability_df = cpk_decoration_result.period_capability_df
            cpm_decoration_result = prepare_capability_decoration(
                period_capability_df=period_capability_df,
                product_dir=product_resource_dir,
                workbook_path=ConfigLoader.get_domain_resource_path("inline_domain", "spc_cpk_cpm_decoration", "spc_cpk_cpm_decoration.xlsx"),
                sheet_name=resolve_capability_decoration_sheet(query_config.prod_code, "cpm"),
                persist_files=covers_capability_week,
                metric="cpm",
                strict_persistence=True,
                reference_date=current_iso_monday,
                **({"spc_decoration_exemptions": spc_decoration_exemptions}
                   if spc_decoration_exemptions is not None else {}),
            )
            period_capability_df = cpm_decoration_result.period_capability_df
            indicators_df = (
                measurements_df[["prod_code", "factory", "step_id", "param_name"]]
                .drop_duplicates()
                .sort_values(["param_name", "step_id", "factory"])
                .reset_index(drop=True)
                if not measurements_df.empty
                else pd.DataFrame(columns=["prod_code", "factory", "step_id", "param_name"])
            )
            return {
                "period_capability_df": period_capability_df,
                "sheet_features_df": sheet_features_df,
                "raw_measurements_df": measurements_df,
                "indicators_df": indicators_df,
                "spc_source_coverage": features_payload.get("spc_source_coverage"),
                "sheet_oos_decoration": features_payload["sheet_oos_decoration"],
                "cpk_decoration": {
                    "decoration_df": cpk_decoration_result.decoration_df,
                    "decoration_path": str(cpk_decoration_result.decoration_path),
                    "decoration_sheet": cpk_decoration_result.decoration_sheet,
                },
                "cpm_decoration": {
                    "decoration_df": cpm_decoration_result.decoration_df,
                    "decoration_path": str(cpm_decoration_result.decoration_path),
                    "decoration_sheet": cpm_decoration_result.decoration_sheet,
                },
            }
        except SheetOosDecorationReadError as exc:
            logger.error(
                "[SPC] sheet OOS decoration workbook read failed: %s",
                exc,
                exc_info=True,
            )
            raise SpcDecorationFileError(
                "SPC sheet OOS decoration workbook could not be read."
            ) from exc
        except Exception as e:
            logger.error("[SPC] report generation failed: %s", e, exc_info=True)
            raise SpcReportBuildError("SPC report generation failed.") from e

    @staticmethod
    def get_spc_report_data(
        _data_port: "SpcDataPort",
        query_config_json: str,
        snapshot_signature: str = "",
        period_sigma_source: str = "",
        product_revision: str = "",
        decision_signature: str = "",
        capability_exempt_param_name_contains: tuple[str, ...] | None = None,
        _sheet_membership_store: SpcSheetMembershipStore | None = None,
        sheet_membership_policy_signature: str = "",
        _sheet_membership_coverage: Callable[[], tuple[date, date]] | None = None,
        *,
        sheet_membership_max_weeks: int | None = None,
    ) -> SpcReportViewModel:
        """Load cached CPM data and construct project ViewModels outside the pickle boundary."""
        resolved_capability_exemptions = (
            tuple(ConfigLoader.get_spc_capability_param_exemptions())
            if capability_exempt_param_name_contains is None
            else tuple(capability_exempt_param_name_contains)
        )
        try:
            query = SpcQueryConfig.model_validate_json(query_config_json)
        except Exception as exc:
            raise SpcReportBuildError("SPC query config is invalid.") from exc
        if _sheet_membership_store is not None and _sheet_membership_coverage is None:
            raise SpcReportBuildError("SPC Sheet membership requires verified source coverage.")
        try:
            date_exclusion = ConfigLoader.get_inline_data_exclusion()
            spc_point_policy = ConfigLoader.get_spc_point_decoration_policy()
            spc_decoration_exemptions = ConfigLoader.get_spc_decoration_param_exemptions()
            alert_min_span_hours = ConfigLoader.get_spc_capability_alert_min_span_hours()
            today = ConfigLoader.get_report_cutoff_policy().boundary()
            _, this_monday = previous_iso_week_range(today)
        except ValueError as exc:
            logger.exception("[SPC] invalid report date exclusion configuration")
            raise SpcReportBuildError("SPC report configuration is invalid.") from exc
        capability_path = ConfigLoader.get_domain_resource_path("inline_domain", "spc_cpk_cpm_decoration", "spc_cpk_cpm_decoration.xlsx")
        capability_stat = get_capability_decoration_signature(
            resolve_product_resource_dir(query.prod_code),
            workbook_path=capability_path,
        )
        capability_signature = (
            str(capability_path.resolve()), *capability_stat,
            f"weekly_span_hours={alert_min_span_hours}",
            ConfigLoader.get_default_decoration_flag("spc_cpk"),
            ConfigLoader.get_default_decoration_flag("spc_cpm"),
            "capability_weekly_reconciliation_v2_week_isolated_points",
        )
        station_suffixes = ConfigLoader.get_aoi_tt_station_suffixes()
        prepared_signature = (
            f"{SPC_WEEKLY_POINT_POLICY}:{PARAM_CLASSIFICATION_SIGNATURE}:{station_suffixes!r}:"
            f"{SPC_POINT_DECORATION_SIGNATURE}:{snapshot_signature}"
        )
        if _sheet_membership_store is not None or sheet_membership_policy_signature:
            # Never relabel an old prepared-data cache with a newly changed
            # physical/time/member policy. This also reaches the shared cache.
            prepared_signature += f":sheet_membership_policy={sheet_membership_policy_signature or MEMBERSHIP_POLICY}"
        payload = SpcReportService.fetch_spc_report_payload(
            _data_port=_data_port,
            query_config_json=query_config_json,
            current_iso_monday=this_monday.date(),
            snapshot_signature=prepared_signature,
            period_sigma_source=period_sigma_source,
            product_revision=product_revision,
            decision_signature=decision_signature,
            capability_exempt_param_name_contains=resolved_capability_exemptions,
            capability_decoration_signature=capability_signature,
            date_exclusion=date_exclusion,
            spc_point_policy=spc_point_policy,
            spc_decoration_exemptions=spc_decoration_exemptions,
            _sheet_membership_coverage=_sheet_membership_coverage,
            _require_native_sheet_membership_coverage=bool(_sheet_membership_store is not None
                and getattr(_data_port, "supports_shared_history_persistence", False)),
        )
        measurements = payload.get("raw_measurements_df")
        if _sheet_membership_store is not None:
            if not isinstance(measurements, pd.DataFrame):
                raise SpcReportBuildError("SPC Sheet membership prepared data unavailable.")
            anchors = [payload.get("period_capability_df")]
            for metric in ("cpk", "cpm"):
                decoration = payload.get(f"{metric}_decoration")
                if isinstance(decoration, dict):
                    anchors.append(decoration.get("decoration_df"))
            try:
                coverage_start, coverage_end = _verified_membership_window(query, _sheet_membership_coverage,
                    source_coverage=payload.get("spc_source_coverage"),
                    require_native=bool(getattr(_data_port, "supports_shared_history_persistence", False)))
                source_proof = payload.get("spc_source_coverage")
                source_generation = (source_proof["source_generation"] if isinstance(source_proof, dict)
                                     else prepared_signature)
                # Outside st.cache_data: the store and COM-free write lifecycle
                # are never serialized into a shared cached payload.
                membership_reference = pd.Timestamp(query.end_date).date() if sheet_membership_max_weeks is not None else None
                publish_spc_sheet_memberships(
                    measurements, store=_sheet_membership_store, product=query.prod_code,
                    start_date=coverage_start, end_date=coverage_end,
                    policy_signature=sheet_membership_policy_signature or MEMBERSHIP_POLICY,
                    source_generation=source_generation, capability_records=anchors,
                    max_weeks=sheet_membership_max_weeks,
                    reference_date=membership_reference,
                )
            except (OSError, ValueError, TypeError, KeyError) as exc:
                logger.error("[SPC] Sheet membership publication failed: product=%s cause=%s",
                             query.prod_code, type(exc).__name__, exc_info=True)
                raise SpcReportBuildError("SPC Sheet membership publication failed.") from exc
        return SpcReportService._view_model_from_payload(payload)
