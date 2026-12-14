"""AOI_RS 报表应用服务：缓存 payload → ViewModel（缓存边界遵循 ADR-0001）。"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import pandas as pd
import streamlit as st

from src.inline_domain.application.shared.decorated_data import resolve_product_resource_dir, resolve_scope_decoration_path
from src.inline_domain.application.shared.oos_history_service import OosHistoryService
from src.inline_domain.application.aoi_rs.dtos import AoiRsQueryConfig
from src.inline_domain.core.aoi_rs.aoi_rs_calculator import (
    build_lot_point_df,
    build_sheet_point_df,
)
from src.inline_domain.application.aoi_rs.decoration_service import prepare_aoi_rs_decoration
from src.inline_domain.core.shared.date_exclusion import InlineDateExclusion
from src.inline_domain.core.shared.decoration_window import DecorationWindow
from src.inline_domain.core.aoi_rs.aoi_rs_special_decoration import (
    AOI_RS_DECORATION_POLICY_VERSION,
    DEFAULT_SHEET_SPEC_RATIOS,
    build_decorated_period_trend_df,
    project_factory_scoped_details,
)
from src.inline_domain.application.shared.ooc_decoration_service import persist_ooc_facts
from src.inline_domain.application.shared.throughput_persistence import (
    persist_throughput_facts,
)
from src.inline_domain.core.shared.ooc_decoration import build_aoi_rs_ooc_detail
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.core.aoi_rs.trend_alerts import (
    AOI_RS_TREND_POLICY_VERSION,
    EVALUATION_COLUMNS,
    HISTORY_LOOKBACK_DAYS,
    evaluate_aoi_rs_trends,
)

if TYPE_CHECKING:
    from src.inline_domain.application.aoi_rs.ports import AoiRsDataPort

logger = logging.getLogger(__name__)


def _covers_full_product(query_config: AoiRsQueryConfig) -> bool:
    """History replacement is safe only for an unfiltered product/date query."""
    return all(
        value is None
        for value in (query_config.factory, query_config.step_id, query_config.rs_code)
    )


class AoiRsReportBuildError(RuntimeError):
    """Raised when an AOI_RS report cannot be built safely."""


@dataclass
class AoiRsReportViewModel:
    """AOI_RS 报表视图模型：明细、分母、规格、图表就绪点帧与指标元数据。"""

    rs_details_df: pd.DataFrame
    pass_through_df: pd.DataFrame
    spec_df: pd.DataFrame
    indicators_df: pd.DataFrame
    lot_points_df: pd.DataFrame
    sheet_points_df: pd.DataFrame
    trend_evaluation_df: pd.DataFrame = field(default_factory=lambda: pd.DataFrame(columns=EVALUATION_COLUMNS))


def _build_indicators(
    rs_details_df: pd.DataFrame,
    spec_df: pd.DataFrame,
) -> pd.DataFrame:
    """指标粒度 = 厂别 + 站点 + RS Code；code_desc 由规格表左连接带出（允许为空）。"""
    if rs_details_df.empty:
        return pd.DataFrame(columns=["prod_code", "factory", "step_id", "rs_code", "code_desc"])

    indicators = (
        rs_details_df[["prod_code", "factory", "step_id", "rs_code"]]
        .drop_duplicates()
        .sort_values(["factory", "step_id", "rs_code"])
        .reset_index(drop=True)
    )
    if not spec_df.empty and {"rs_code", "code_desc"}.issubset(spec_df.columns):
        desc_map = (
            spec_df[["rs_code", "code_desc"]]
            .dropna(subset=["code_desc"])
            .drop_duplicates(subset=["rs_code"])
        )
        indicators = indicators.merge(desc_map, on="rs_code", how="left")
    else:
        indicators["code_desc"] = pd.NA
    return indicators


def _build_chart_points(
    rs_details_df: pd.DataFrame,
    pass_through_df: pd.DataFrame,
    spec_df: pd.DataFrame,
    prod_code: str,
    product_revision: str = "",
    decision_signature: str = "",
    coverage_start: pd.Timestamp | None = None,
    coverage_end: pd.Timestamp | None = None,
    persist_shared_history: bool = False,
    special_factories: tuple[str, ...] = (),
    exempt_param_name_contains: tuple[str, ...] | None = None,
    decoration_window: DecorationWindow | None = None,
    sheet_spec_ratios: tuple[float, float] = DEFAULT_SHEET_SPEC_RATIOS,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build chart-ready lot/sheet point frames after tri-state workbook decoration.

    修饰统一位于 service 层（D4：是否修饰由 application 层决定，前端只渲染）。
    指定厂别先按 Sheet 规格截断，再重算 Lot 并按 LOT_RATIO 归零；其余厂别沿用常规修饰。
    工作簿 flag=Delete 删除图点、False 保留当前阶段值、True（默认）修饰。
    product_revision/decision_signature 透传到 core 刷新门控。
    """
    result = prepare_aoi_rs_decoration(
        build_lot_point_df(rs_details_df, pass_through_df),
        build_sheet_point_df(rs_details_df),
        spec_df,
        workbook_path=resolve_scope_decoration_path('aoi_rs'),
        product_dir=resolve_product_resource_dir(prod_code, scope="aoi_rs"),
        prod_code=prod_code,
        exempt_param_name_contains=(
            ConfigLoader.get_auto_decoration_param_exemptions()
            if exempt_param_name_contains is None
            else exempt_param_name_contains
        ),
        scope="aoi_rs",
        product_revision=product_revision,
        decision_signature=decision_signature,
        rs_details_df=rs_details_df,
        special_factories=special_factories,
        pass_through_df=pass_through_df,
        decoration_window=decoration_window,
        sheet_spec_ratios=sheet_spec_ratios,
    )
    if (
        persist_shared_history
        and coverage_start is not None
        and coverage_end is not None
    ):
        product_dir = resolve_product_resource_dir(prod_code, scope="aoi_rs")
        persist_ooc_facts(
            scope="aoi_rs",
            prod_code=prod_code,
            detail_df=build_aoi_rs_ooc_detail(),
            key_columns=["prod_code", "step_id", "rs_code", "point_id"],
            workbook_path=resolve_scope_decoration_path('aoi_rs', alarm_type="ooc"),
            product_dir=product_dir,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            product_revision=product_revision,
            decision_signature=decision_signature,
            exempt_param_name_contains=exempt_param_name_contains,
        )
        persist_throughput_facts(
            scope="aoi_rs",
            prod_code=prod_code,
            details=pass_through_df,
            event_time_column="start_time",
            item_id_column="sheet_id",
            product_dir=product_dir,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
        )
    return result.lot_points_df, result.sheet_points_df


def evaluate_report_trend(details, throughput, indicators, reference,
                          factories, window, version: str = "") -> pd.DataFrame:
    """Evaluate the decorated density using the actual RS parameter rows."""
    from src.inline_domain.core.shared.aoi_trace import attach_members

    target_day = pd.Timestamp(reference) - pd.Timedelta(days=1)
    trend = build_decorated_period_trend_df(
        details, throughput, reference,
        special_factories=factories, decoration_window=window,
        daily_end_date=target_day.date(),
        daily_start_date=(target_day - pd.Timedelta(days=HISTORY_LOOKBACK_DAYS)).date(),
    )
    evaluation = evaluate_aoi_rs_trends(trend, indicators, reference_date=reference)
    return attach_members("aoi_rs", reference, evaluation, details, version)


class AoiRsReportService:
    """AOI_RS 报表应用服务。"""

    @staticmethod
    def _empty_payload() -> dict[str, object]:
        return {
            "rs_details_df": pd.DataFrame(),
            "pass_through_df": pd.DataFrame(),
            "spec_df": pd.DataFrame(),
            "indicators_df": pd.DataFrame(),
            "lot_points_df": pd.DataFrame(),
            "sheet_points_df": pd.DataFrame(),
            "trend_evaluation_df": pd.DataFrame(columns=EVALUATION_COLUMNS),
        }

    @staticmethod
    def _view_model_from_payload(payload: dict[str, object]) -> AoiRsReportViewModel:
        def _df(key: str) -> pd.DataFrame:
            value = payload.get(key)
            return value if isinstance(value, pd.DataFrame) else pd.DataFrame()

        return AoiRsReportViewModel(
            rs_details_df=_df("rs_details_df"),
            pass_through_df=_df("pass_through_df"),
            spec_df=_df("spec_df"),
            indicators_df=_df("indicators_df"),
            lot_points_df=_df("lot_points_df"),
            sheet_points_df=_df("sheet_points_df"),
            trend_evaluation_df=_df("trend_evaluation_df"),
        )

    @staticmethod
    @st.cache_data(
        show_spinner=False,
        max_entries=16,
        ttl=ConfigLoader.get_cache_ttl_seconds(),
    )
    def fetch_aoi_rs_report_payload(
        _data_port: "AoiRsDataPort",
        query_config_json: str,
        snapshot_signature: str = "",
        product_revision: str = "",
        decision_signature: str = "",
        decoration_policy_version: str = AOI_RS_DECORATION_POLICY_VERSION,
        special_factories: tuple[str, ...] = (),
        date_exclusion: InlineDateExclusion | None = None,
        exempt_param_name_contains: tuple[str, ...] | None = None,
        decoration_window: DecorationWindow | None = None,
        trend_policy_version: str = AOI_RS_TREND_POLICY_VERSION,
        sheet_spec_ratios: tuple[float, float] = DEFAULT_SHEET_SPEC_RATIOS,
    ) -> dict[str, object]:
        """缓存仅含 DataFrame 的原生 payload；构建失败向上抛出。

        max_entries=16 覆盖已启用产品及短期 revision；TTL 由 config/global.yaml 的
        application.cache_ttl_hours 统一配置。product_revision /
        decision_signature 进入缓存 key 并透传到 core 刷新门控：页头刷新
        或用户编辑决策台账会换 key 立即重建，不受周期 TTL 遮挡。
        decoration_policy_version 与 special_factories 使规则或厂别配置变更后重建投影。
        decoration_window 包含专用修饰的显示日期首尾，配置与当天变化后换 key。
        sheet_spec_ratios 包含 Sheet 触发阈值与哈希上限比例，配置变化后换 key。
        date_exclusion 包含解析后的结束日期，配置或当天变化后重建报表。
        trend_policy_version 标识昨日两类趋势判定，规则变更后重建派生预警。
        """
        try:
            query_config = AoiRsQueryConfig.model_validate_json(query_config_json)
        except Exception as exc:
            logger.error("[AOI_RS] query config parse failed: %s", exc, exc_info=True)
            raise AoiRsReportBuildError("AOI_RS query config is invalid.") from exc

        try:
            exemptions = (
                tuple(ConfigLoader.get_auto_decoration_param_exemptions())
                if exempt_param_name_contains is None
                else exempt_param_name_contains
            )
            rs_details_df = _data_port.get_rs_details(query_config)
            # Throughput and configured Codes remain meaningful when no RS defects
            # were recorded. Weekly exports must distinguish zero from no passage.
            pass_through_df = _data_port.get_pass_through(query_config)
            spec_df = _data_port.get_rs_spec_limits(query_config.prod_code)
            persist_shared_history = bool(
                getattr(_data_port, "supports_shared_history_persistence", False)
            )
            if rs_details_df.empty:
                coverage_start, coverage_end = OosHistoryService.inclusive_date_window(
                    query_config.start_date, query_config.end_date
                )
                if persist_shared_history and _covers_full_product(query_config):
                    product_dir = resolve_product_resource_dir(
                        query_config.prod_code, scope="aoi_rs"
                    )
                    persist_ooc_facts(
                        scope="aoi_rs",
                        prod_code=query_config.prod_code,
                        detail_df=build_aoi_rs_ooc_detail(),
                        key_columns=["prod_code", "step_id", "rs_code", "point_id"],
                        workbook_path=resolve_scope_decoration_path('aoi_rs', alarm_type="ooc"),
                        product_dir=product_dir,
                        coverage_start=coverage_start,
                        coverage_end=coverage_end,
                        product_revision=product_revision,
                        decision_signature=decision_signature,
                        exempt_param_name_contains=exemptions,
                    )
                    persist_throughput_facts(
                        scope="aoi_rs",
                        prod_code=query_config.prod_code,
                        details=pass_through_df,
                        event_time_column="start_time",
                        item_id_column="sheet_id",
                        product_dir=product_dir,
                        coverage_start=coverage_start,
                        coverage_end=coverage_end,
                    )
                payload = AoiRsReportService._empty_payload()
                payload.update(pass_through_df=pass_through_df, spec_df=spec_df)
                return payload
            # 超规修饰在 service 层完成：By Lot 用 LOT_RATIO 规格、By Sheet 用
            # SHEET_ID/GLASS_ID 规格，分别产出图表就绪的修饰后点帧（D4）；
            # scope 门控决定是否真正落盘
            coverage_start, coverage_end = OosHistoryService.inclusive_date_window(
                query_config.start_date, query_config.end_date
            )
            lot_points_df, sheet_points_df = _build_chart_points(
                rs_details_df,
                pass_through_df,
                spec_df,
                query_config.prod_code,
                product_revision=product_revision,
                decision_signature=decision_signature,
                coverage_start=(coverage_start if _covers_full_product(query_config) else None),
                coverage_end=(coverage_end if _covers_full_product(query_config) else None),
                persist_shared_history=persist_shared_history,
                special_factories=special_factories,
                exempt_param_name_contains=exemptions,
                decoration_window=decoration_window,
                sheet_spec_ratios=sheet_spec_ratios,
            )
            indicators_df = _build_indicators(rs_details_df, spec_df)
            projected_details = project_factory_scoped_details(
                rs_details_df, sheet_points_df, special_factories,
                decoration_window=decoration_window,
            )
            report_date = pd.Timestamp(query_config.end_date).date()
            evaluation = evaluate_report_trend(
                projected_details, pass_through_df, indicators_df, report_date,
                special_factories, decoration_window, snapshot_signature,
            )
            return {
                "rs_details_df": projected_details,
                "pass_through_df": pass_through_df,
                "spec_df": spec_df,
                "indicators_df": indicators_df,
                "lot_points_df": lot_points_df,
                "sheet_points_df": sheet_points_df,
                "trend_evaluation_df": evaluation,
            }
        except Exception as exc:
            logger.error("[AOI_RS] report generation failed: %s", exc, exc_info=True)
            raise AoiRsReportBuildError("AOI_RS report generation failed.") from exc

    @staticmethod
    def get_aoi_rs_report_data(
        _data_port: "AoiRsDataPort",
        query_config_json: str,
        snapshot_signature: str = "",
        product_revision: str = "",
        decision_signature: str = "",
    ) -> AoiRsReportViewModel:
        """在 Streamlit pickle 缓存边界外构造 ViewModel。"""
        try:
            product = AoiRsQueryConfig.model_validate_json(query_config_json).prod_code
        except ValueError as exc:
            raise AoiRsReportBuildError("AOI_RS query config is invalid.") from exc
        try:
            factories = tuple(ConfigLoader.get_aoi_rs_special_decoration_factories(product))
            date_exclusion = ConfigLoader.get_inline_data_exclusion()
            decoration_window = ConfigLoader.get_aoi_rs_special_decoration_window()
            sheet_spec_ratios = ConfigLoader.get_aoi_rs_special_decoration_sheet_ratios()
        except ValueError as exc:
            logger.exception("[AOI_RS] invalid report decoration configuration")
            raise AoiRsReportBuildError("AOI_RS report configuration is invalid.") from exc
        payload = AoiRsReportService.fetch_aoi_rs_report_payload(
            _data_port=_data_port,
            query_config_json=query_config_json,
            snapshot_signature=snapshot_signature,
            product_revision=product_revision,
            decision_signature=decision_signature,
            decoration_policy_version=AOI_RS_DECORATION_POLICY_VERSION,
            special_factories=factories,
            date_exclusion=date_exclusion,
            exempt_param_name_contains=tuple(ConfigLoader.get_auto_decoration_param_exemptions()),
            decoration_window=decoration_window,
            trend_policy_version=AOI_RS_TREND_POLICY_VERSION,
            sheet_spec_ratios=sheet_spec_ratios,
        )
        return AoiRsReportService._view_model_from_payload(payload)
