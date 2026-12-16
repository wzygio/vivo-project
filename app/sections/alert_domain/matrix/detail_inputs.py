"""Load one published detail selection, then enrich its charts independently."""
from __future__ import annotations

from collections.abc import Callable
from datetime import date
from functools import partial
import logging
from typing import Any

import pandas as pd

from app.sections.alert_domain.matrix.alert_matrix_cache import MATRIX_CACHE_BASE_SIGNATURE
from src.yield_domain.infrastructure.publication_inputs import YIELD_SNAPSHOT_SIGNATURE_BASE
from app.sections.inline_domain.shared.alert_center import filter_report_by_alert_keys
from app.sections.shared import alert_results
from app.sections.shared.published_alert_snapshots import PUBLISHED_ALERT_ROWS, load_published_detail
from src.alert_domain.core.matrix.registry import build_alert_matrix_signature
from src.alert_domain.core.shared.results import CELL_STATE_ALERT, CELL_STATE_ERROR
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.indicator_cache import (
    build_indicator_product_cache_signature, get_indicator_product_revision,
)

logger = logging.getLogger(__name__)
DetailLoader = Callable[[str, date], dict[str, Any]]
_SPC_FRAMES = ("period_capability_df", "sheet_features_df", "raw_measurements_df")
_OOS_FRAMES = (*_SPC_FRAMES, "tt_details_df", "rs_details_df", "pass_through_df",
               "spec_df", "indicators_df", "lot_points_df", "sheet_points_df")


def _resolve_db_manager(db_manager: Any) -> Any:
    if db_manager is not None:
        return db_manager
    from src.shared_kernel.infrastructure.db_handler import DatabaseManager
    return DatabaseManager()


def _report_end_date() -> date:
    """与各单产品报表页一致的时间窗终点（起点由各域 get_default_*_start_date 推导）。"""
    from src.inline_domain.application.monitor.monitor_service import (
        MonitorAnalysisService,
    )

    _, end_dt = MonitorAnalysisService.get_time_window()
    return end_dt.date()


def _load_spc_view(db_manager: Any, prod_code: str):
    """SPC 报表 ViewModel（复用 SPC 页装配；payload 层 L2 缓存）。"""
    from app.sections.inline_domain.spc.spc_dashboard import (
        SPC_REPORT_CACHE_INDICATORS,
        SPC_REPORT_CACHE_SIGNATURE,
        get_default_spc_start_date,
    )
    from src.inline_domain.application.shared.decision_signature import (
        get_scope_decision_signature,
    )
    from src.inline_domain.application.spc.dtos import SpcQueryConfig
    from src.inline_domain.application.spc.spc_service import SpcReportService
    from src.inline_domain.composition import build_spc_input_signature, build_spc_repository

    end_date = _report_end_date()
    start_date = get_default_spc_start_date(end_date)
    query_config = SpcQueryConfig(
        prod_code=prod_code,
        start_date=start_date.strftime("%Y-%m-%d"),
        end_date=end_date.strftime("%Y-%m-%d"),
        data_type_filter="SPC",
    )
    product_signature = build_indicator_product_cache_signature(
        SPC_REPORT_CACHE_SIGNATURE, prod_code, SPC_REPORT_CACHE_INDICATORS,
    )
    return SpcReportService.get_spc_report_data(
        _data_port=build_spc_repository(db_manager, prod_code),
        query_config_json=query_config.model_dump_json(),
        snapshot_signature=f"{product_signature}:{build_spc_input_signature(prod_code)}",
        period_sigma_source=ConfigLoader.get_spc_period_sigma_source(),
        product_revision=product_signature,
        decision_signature=get_scope_decision_signature("spc", prod_code),
    )


def _load_oos_charts(
    scope: str, active_db: Any, prod_code: str, alerts_df: pd.DataFrame,
) -> dict[str, Any]:
    end_date = _report_end_date()
    frames: dict[str, pd.DataFrame] = {}

    if scope == "spc":
        from app.sections.inline_domain.spc.spc_dashboard import (
            CPK_ALERT_KEY_COLUMN_MAP,
        )

        view = _load_spc_view(active_db, prod_code)
        for name, frame in (
            ("period_capability_df", view.period_capability_df),
            ("sheet_features_df", view.sheet_features_df),
            ("raw_measurements_df", view.raw_measurements_df),
        ):
            frames[name] = filter_report_by_alert_keys(
                frame, alerts_df, CPK_ALERT_KEY_COLUMN_MAP
            )
    elif scope == "ctq":
        from app.sections.inline_domain.ctq.ctq_dashboard import (
            CTQ_OOS_ALERT_KEY_COLUMN_MAP,
            get_default_ctq_start_date,
        )
        from src.inline_domain.application.ctq.ctq_service import CtqReportService
        from src.inline_domain.application.shared.decision_signature import (
            get_scope_decision_signature,
        )
        from src.inline_domain.application.spc.dtos import SpcQueryConfig
        from src.inline_domain.composition import build_ctq_repository

        start_date = get_default_ctq_start_date(end_date)
        query_config = SpcQueryConfig(
            prod_code=prod_code,
            start_date=start_date.strftime("%Y-%m-%d"),
            end_date=end_date.strftime("%Y-%m-%d"),
            data_type_filter="CTQ",
        )
        view = CtqReportService.get_ctq_report_data(
            _data_port=build_ctq_repository(active_db, prod_code),
            query_config_json=query_config.model_dump_json(),
            snapshot_signature=build_indicator_product_cache_signature(
                MATRIX_CACHE_BASE_SIGNATURE, prod_code, ("ctq_oos",)
            ),
            product_revision=get_indicator_product_revision("ctq_oos", prod_code),
            decision_signature=get_scope_decision_signature("ctq", prod_code),
        )
        for name, frame in (
            ("sheet_features_df", view.sheet_features_df),
            ("raw_measurements_df", view.raw_measurements_df),
        ):
            frames[name] = filter_report_by_alert_keys(
                frame, alerts_df, CTQ_OOS_ALERT_KEY_COLUMN_MAP
            )
    elif scope == "aoi_tt":
        from app.sections.inline_domain.aoi_tt.aoi_tt_dashboard import (
            AOI_TT_ALERT_KEY_MAP,
            get_default_aoi_tt_start_date,
        )
        from src.inline_domain.application.aoi_tt.aoi_tt_service import (
            AoiTtReportService,
        )
        from src.inline_domain.application.aoi_tt.dtos import AoiTtQueryConfig
        from src.inline_domain.application.shared.decision_signature import (
            get_scope_decision_signature,
        )
        from src.inline_domain.composition import build_aoi_tt_repository

        start_date = get_default_aoi_tt_start_date(end_date)
        query_config = AoiTtQueryConfig(
            prod_code=prod_code,
            start_date=start_date.strftime("%Y-%m-%d"),
            end_date=end_date.strftime("%Y-%m-%d"),
        )
        view = AoiTtReportService.get_aoi_tt_report_data(
            _data_port=build_aoi_tt_repository(active_db, prod_code),
            query_config_json=query_config.model_dump_json(),
            snapshot_signature=build_indicator_product_cache_signature(
                MATRIX_CACHE_BASE_SIGNATURE, prod_code, ("aoi_tt_oos",)
            ),
            product_revision=get_indicator_product_revision("aoi_tt_oos", prod_code),
            decision_signature=get_scope_decision_signature("aoi_tt", prod_code),
        )
        frames["tt_details_df"] = filter_report_by_alert_keys(
            view.tt_details_df, alerts_df, AOI_TT_ALERT_KEY_MAP
        )
        frames["indicators_df"] = filter_report_by_alert_keys(
            view.indicators_df, alerts_df, AOI_TT_ALERT_KEY_MAP
        )
        frames["spec_df"] = view.spec_df
    elif scope == "aoi_rs":
        from app.sections.inline_domain.aoi_rs.aoi_rs_dashboard import (
            AOI_RS_ALERT_KEY_MAP,
            AOI_RS_ALERT_PASS_THROUGH_KEY_MAP,
            get_default_aoi_rs_start_date,
        )
        from src.inline_domain.application.aoi_rs.aoi_rs_service import (
            AoiRsReportService,
        )
        from src.inline_domain.application.aoi_rs.dtos import AoiRsQueryConfig
        from src.inline_domain.application.shared.decision_signature import (
            get_scope_decision_signature,
        )
        from src.inline_domain.composition import build_aoi_rs_repository

        start_date = get_default_aoi_rs_start_date(end_date)
        query_config = AoiRsQueryConfig(
            prod_code=prod_code,
            start_date=start_date.strftime("%Y-%m-%d"),
            end_date=end_date.strftime("%Y-%m-%d"),
        )
        view = AoiRsReportService.get_aoi_rs_report_data(
            _data_port=build_aoi_rs_repository(active_db, prod_code),
            query_config_json=query_config.model_dump_json(),
            snapshot_signature=build_indicator_product_cache_signature(
                MATRIX_CACHE_BASE_SIGNATURE, prod_code, ("aoi_rs_oos",)
            ),
            product_revision=get_indicator_product_revision("aoi_rs_oos", prod_code),
            decision_signature=get_scope_decision_signature("aoi_rs", prod_code),
        )
        frames["rs_details_df"] = filter_report_by_alert_keys(
            view.rs_details_df, alerts_df, AOI_RS_ALERT_KEY_MAP
        )
        frames["pass_through_df"] = filter_report_by_alert_keys(
            view.pass_through_df, alerts_df, AOI_RS_ALERT_PASS_THROUGH_KEY_MAP
        )
        frames["indicators_df"] = filter_report_by_alert_keys(
            view.indicators_df, alerts_df, AOI_RS_ALERT_KEY_MAP
        )
        frames["lot_points_df"] = filter_report_by_alert_keys(
            view.lot_points_df, alerts_df, AOI_RS_ALERT_KEY_MAP
        )
        frames["sheet_points_df"] = filter_report_by_alert_keys(
            view.sheet_points_df, alerts_df, AOI_RS_ALERT_KEY_MAP
        )
        frames["spec_df"] = view.spec_df

    return {"frames": frames, "end_date": end_date.isoformat()}


def _load_capability_charts(db_manager: Any, product: str, alerts_df: pd.DataFrame) -> dict:
    from app.sections.inline_domain.spc.spc_dashboard import filter_spc_report_by_alerts

    view = _load_spc_view(db_manager, product)
    return {
        "frames": {
            name: filter_spc_report_by_alerts(getattr(view, name), alerts_df)
            for name in _SPC_FRAMES
        },
        "end_date": _report_end_date().isoformat(),
    }


def _spc_detail_signature(prod_code: str, cell_signature: str) -> str:
    """三图数据跟踪 SPC 输入版本，独立于矩阵台账判据缓存。"""
    from app.sections.inline_domain.spc.spc_dashboard import SPC_REPORT_CACHE_INDICATORS
    from src.inline_domain.application.shared.decision_signature import (
        get_scope_decision_signature,
    )

    return build_alert_matrix_signature(products=(prod_code,), components={
        "cell": cell_signature,
        "revision": build_indicator_product_cache_signature(
            "spc_detail_indicator_charts_v1", prod_code,
            SPC_REPORT_CACHE_INDICATORS,
        ),
        "decision": get_scope_decision_signature("spc", prod_code),
        "end_date": _report_end_date().isoformat(),
        "sigma_source": ConfigLoader.get_spc_period_sigma_source(),
    })


def _yield_detail_signature(prod_code: str, cell_signature: str) -> str:
    """详情包含跨指标图像；其缓存独立跟踪完整输入，不扩大矩阵判据的依赖。"""
    from yield_domain.application.yield_service import YieldAnalysisService

    config = ConfigLoader.load_config(prod_code)
    product_dir = ConfigLoader.get_domain_resource_dir("yield_domain") / prod_code
    return build_alert_matrix_signature(products=(prod_code,), components={
        "cell": cell_signature,
        "inputs": YieldAnalysisService.build_cache_context(config, product_dir),
        "revision": build_indicator_product_cache_signature(
            "yield_detail_complete_v2", prod_code,
            ("yield_trend_fluctuation", "yield_lot_oos", "yield_sheet_oos"),
        ),
    })


def _load_yield_charts(db_manager: Any, prod_code: str) -> dict:
    """Only acquire chart data. The saved selection already contains the alert records."""
    from yield_domain.application.yield_service import YieldAnalysisService

    config = ConfigLoader.load_config(prod_code)
    product_dir = ConfigLoader.get_domain_resource_dir("yield_domain") / prod_code
    snapshot_signature = build_indicator_product_cache_signature(
        YIELD_SNAPSHOT_SIGNATURE_BASE, prod_code,
        ("yield_trend_fluctuation",),
    )
    lot_signature = build_indicator_product_cache_signature(
        YIELD_SNAPSHOT_SIGNATURE_BASE, prod_code, ("yield_lot_oos",),
    )
    sheet_signature = build_indicator_product_cache_signature(
        YIELD_SNAPSHOT_SIGNATURE_BASE, prod_code, ("yield_sheet_oos",),
    )
    cache_context = YieldAnalysisService.build_cache_context(config, product_dir)
    # read_only=True：矩阵详情只读消费，不触发良损修饰表回写（与矩阵一致）。
    mwd_code_data = YieldAnalysisService.get_code_level_trend_data(
        config, product_dir,
        _db_manager=db_manager,
        snapshot_signature=snapshot_signature,
        read_only=True,
        analysis_start_date=cache_context["analysis_start_date"],
        analysis_end_date=cache_context["analysis_end_date"],
        modifier_signature=cache_context["modifier_signature"],
    )
    lot_data = YieldAnalysisService.get_lot_defect_rates(
        config, product_dir,
        _db_manager=db_manager,
        snapshot_signature=lot_signature,
        read_only=True,
        **cache_context,
    )
    sheet_data = YieldAnalysisService.get_sheet_defect_rates(
        config, product_dir,
        _db_manager=db_manager,
        snapshot_signature=sheet_signature,
        read_only=True,
        **cache_context,
    )
    mapping_data = YieldAnalysisService.get_mapping_data(
        config,
        _db_manager=db_manager,
        snapshot_signature=snapshot_signature,
        product_dir=product_dir,
        read_only=True,
        analysis_start_date=cache_context["analysis_start_date"],
        analysis_end_date=cache_context["analysis_end_date"],
        modifier_signature=cache_context["modifier_signature"],
    )
    warning_lines = YieldAnalysisService.load_static_warning_lines(
        config,
        product_dir,
        lot_signature,
        warning_signature=cache_context["warning_signature"],
    )

    return {
        "mwd_code_data": mwd_code_data or {},
        "lot_data": lot_data or {},
        "sheet_data": sheet_data or {},
        "mapping_data": mapping_data,
        "warning_lines": warning_lines or {},
        "hotspot_scripts": config.processing.get("mapping_hotspot_script", []),
        "mapping_layout": config.processing.get("mapping_layout"),
        "product_code": prod_code,
    }


def _saved_bundle(row: str, product: str, reference: date, saved: dict) -> dict:
    """Build a renderable payload even if every optional chart input is unavailable."""
    if row == "qtime_sheet_oos":
        return {
            "kind": "qtime", "alerts_df": saved["records"], "details_df": pd.DataFrame(),
            "total_lots": saved.get("metadata", {}).get("total_lots", 0),
            "reference_date": reference.isoformat(),
        }
    if row.startswith("yield_"):
        return {
            "kind": "yield", "yield_mode": "lot" if row == "yield_lot_oos" else "trend",
            "records": saved["records"].to_dict("records"), "product_code": product,
            "mwd_code_data": {}, "lot_data": {}, "sheet_data": {}, "mapping_data": None,
            "warning_lines": {}, "hotspot_scripts": [], "mapping_layout": None,
        }
    capability = row in alert_results.CAPABILITY_ROWS
    return {
        "kind": row.removesuffix("_trend") if capability else "oos",
        "scope": row.removesuffix("_oos"), "alerts_df": saved["alerts"],
        "frames": {name: pd.DataFrame() for name in (_SPC_FRAMES if capability else _OOS_FRAMES)},
        "end_date": reference.isoformat(),
    }


def load_detail(
    row: str, product: str, reference: date, *, db_manager: Any = None, charts: bool = True,
) -> dict:
    """The published selection is authoritative, including when it has just changed."""
    saved = alert_results.read_alert_result(row, product, reference)
    if saved["state"] == CELL_STATE_ERROR:
        raise ValueError("Saved alert result is unavailable")
    bundle = _saved_bundle(row, product, reference, saved)
    if saved["state"] != CELL_STATE_ALERT or row == "qtime_sheet_oos":
        return bundle
    if not charts:
        return {**bundle, "chart_unavailable": True}
    try:
        active_db = _resolve_db_manager(db_manager)
        if row.startswith("yield_"):
            bundle.update(_load_yield_charts(active_db, product))
        else:
            alerts = saved["alerts"].copy()
            if row in alert_results.CAPABILITY_ROWS:
                bundle.update(_load_capability_charts(active_db, product, alerts))
            else:
                bundle.update(_load_oos_charts(bundle["scope"], active_db, product, alerts))
            if db_manager is None:
                from app.utils.step_labels import get_cached_step_description_map

                bundle["step_desc_map"] = get_cached_step_description_map(active_db)
    except Exception as exc:
        logger.warning("Optional chart unavailable row=%s product=%s type=%s",
                       row, product, type(exc).__name__)
        bundle["chart_unavailable"] = True
    return bundle


def build_default_detail_loaders(db_manager: Any = None) -> dict[str, DetailLoader]:
    rows = (*alert_results.INLINE_OOS_ROWS, *alert_results.CAPABILITY_ROWS,
            "yield_lot_oos", "yield_trend_fluctuation", "qtime_sheet_oos")
    return {
        **{row: partial(load_detail, row, db_manager=db_manager) for row in rows},
        **{row: partial(load_published_detail, row) for row in PUBLISHED_ALERT_ROWS},
    }
