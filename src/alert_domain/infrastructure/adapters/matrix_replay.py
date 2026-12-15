"""Explicit replay of pre-publication inputs for offline comparisons.

Production uses PublishedWorkbookSource exclusively. This adapter accepts historical
fixture loaders and never participates in a missing-publication fallback.
"""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

from src.yield_domain.core.sheet_lot.lot_alerts import compute_lot_oos_records
from src.alert_domain.core.matrix.registry import matrix_cell as _cell
from src.alert_domain.core.shared.results import (
    CELL_STATE_ALERT, CELL_STATE_ERROR, CELL_STATE_NO_DATA, CELL_STATE_OK,
)
from src.inline_domain.core.monitor.cpk_latest import latest_capability_alerts, normalize_latest_cpk
from src.inline_domain.core.shared.alert_ledger_names import OOS_WORKBOOK_NAMES
from src.inline_domain.core.aoi_rs.aoi_rs_decoration import AOI_RS_OOS_KEY_COLUMNS
from src.inline_domain.core.aoi_tt.aoi_tt_decoration import AOI_TT_OOS_KEY_COLUMNS
from src.inline_domain.core.shared.limit_alerts import (
    build_limit_alerts,
    previous_iso_week_range,
)
from src.inline_domain.infrastructure.shared.alert_ledger_repository import (
    AlertLedgerReadError,
    load_alert_ledger,
)
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.core.shared.date_exclusion import exclude_inline_period_records
from src.shared_kernel.data_health import get_data_health
from src.inline_domain.infrastructure.shared.resource_paths import scope_decoration_path
from yield_domain.application.alert_service import AlertService

_UNSET = object()


@dataclass
class ReplayMatrixContext:
    """矩阵计算的依赖注入容器（测试可全部替换为 fake）。

    - ``inline_resource_dir``：4 个 Inline OOS 修饰工作簿所在目录；
      None 时按 ``ConfigLoader.get_domain_resource_dir("inline_domain")`` 解析；
    - ``spc_cpk_loader`` / ``spc_cpm_loader``：读取各自已保存的能力明细；
    - ``yield_lot_loader``：(prod_code) -> (lot_data, warning_lines) | None；
    - ``yield_trend_loader``：(prod_code) -> (mwd_group_data, mwd_code_data) | None；
    - ``qtime_monitoring_loader``：() -> (details_df, alerts_df)，全产品一次拉取，
      首次调用后在本次构建内 memoize（含异常），避免逐产品重复打库。
    """

    reference_date: date
    inline_resource_dir: Path | None = None
    spc_cpk_loader: Callable[[str], pd.DataFrame | None] | None = None
    yield_lot_loader: Callable[[str], tuple[Any, Mapping[str, Any]] | None] | None = None
    yield_trend_loader: Callable[[str], tuple[Any, Any] | None] | None = None
    yield_health_loader: Callable[[str, str], Mapping[str, str]] | None = None
    qtime_monitoring_loader: Callable[[], tuple[pd.DataFrame, pd.DataFrame]] | None = None
    oos_product_loader: Callable[[str, str, Path], Any] | None = None
    spc_cpm_loader: Callable[[str], pd.DataFrame | None] | None = None
    yield_result_loader: Callable[[str, str], Any] | None = None
    published_alert_loader: Callable[[str, str, date], dict] | None = None
    _qtime_monitoring_memo: Any = field(default=_UNSET, repr=False)

    def get_qtime_monitoring(self) -> tuple[pd.DataFrame, pd.DataFrame]:
        """全产品 Q-Time (details, alerts)，本次构建内只拉取一次；异常同样被记住并重抛。"""
        if self._qtime_monitoring_memo is _UNSET:
            try:
                loader = self.qtime_monitoring_loader
                self._qtime_monitoring_memo = ("ok", loader() if loader else None)
            except Exception as exc:  # noqa: BLE001 - 异常入 memo，由各单元格统一降级
                self._qtime_monitoring_memo = ("error", exc)
        status, payload = self._qtime_monitoring_memo
        if status == "error":
            raise payload
        return payload


    def alert_result_loader(self, row_key: str, product: str, reference_date: date) -> dict:
        try:
            if row_key in _REPLAY:
                return _REPLAY[row_key](product, self)
            if self.published_alert_loader is not None:
                return self.published_alert_loader(row_key, product, reference_date)
            return _cell(row_key, product, CELL_STATE_ERROR, "预警结果暂不可用。")
        except Exception as exc:
            return _cell(row_key, product, CELL_STATE_ERROR, _error_message(exc))


def _extract_factories(frame: pd.DataFrame | None, column: str) -> tuple[str, ...]:
    """从预警记录帧提取厂别列表：排序去重、大小写归一；缺列/空帧返回空。"""
    if frame is None or frame.empty or column not in frame.columns:
        return ()
    values = {str(value).strip().upper() for value in frame[column].dropna()}
    return tuple(sorted(value for value in values if value))


def _error_message(exc: Exception) -> str:
    """用户可读的简短原因：不泄露堆栈，已知读取失败给固定文案。"""
    if isinstance(exc, AlertLedgerReadError):
        return "修饰工作簿读取失败，请确认文件可正常打开且未被锁定"
    text = str(exc).strip()
    if text:
        return text[:200]
    return f"加载失败（{type(exc).__name__}）"


def _alerts_cell(
    row_key: str,
    prod_code: str,
    has_alerts: bool,
    alert_factories: Iterable[str] = (),
) -> dict[str, Any]:
    return _cell(
        row_key,
        prod_code,
        CELL_STATE_ALERT if has_alerts else CELL_STATE_OK,
        alert_factories=alert_factories if has_alerts else (),
    )


# ---------------------------------------------------------------------------
# Inline OOS 行（aoi_rs / aoi_tt / spc / ctq）：flag=FALSE 且时间 ∈ 上一 ISO 周
# ---------------------------------------------------------------------------
def _oos_evaluator(
    *,
    row_key: str,
    scope: str,
    time_column: str,
    key_columns: Iterable[str] | None = None,
) -> Callable[[str, ReplayMatrixContext], dict[str, str]]:
    def evaluate(prod_code: str, context: ReplayMatrixContext) -> dict[str, str]:
        configured_root = ConfigLoader.get_domain_resource_dir("inline_domain")
        explicit_override = (
            context.inline_resource_dir is not None
            and Path(context.inline_resource_dir).resolve() != configured_root.resolve()
        )
        resource_dir = (
            Path(context.inline_resource_dir)
            if explicit_override
            else scope_decoration_path(scope).parent
        )
        projected_time_column = time_column
        if context.oos_product_loader is not None:
            result = context.oos_product_loader(scope, prod_code, resource_dir)
            decoration_df = result.decorated_df
            projected_time_column = "event_time"
        else:
            file_name = OOS_WORKBOOK_NAMES[scope] if explicit_override else scope_decoration_path(scope).name
            if not (resource_dir / file_name).exists():
                return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "修饰工作簿不存在")
            decoration_df = load_alert_ledger(
                resource_dir,
                file_name=file_name,
                sheet_name=prod_code,
                key_columns=key_columns,
            )
        if decoration_df.empty or "flag" not in decoration_df.columns:
            return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "无该产品修饰数据")
        if projected_time_column not in decoration_df.columns:
            return _cell(
                row_key, prod_code, CELL_STATE_NO_DATA, f"缺少时间列 {projected_time_column}"
            )
        if decoration_df.empty:
            return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "无可用监控数据")
        alerts_df = build_limit_alerts(
            decoration_df,
            time_column=projected_time_column,
            reference_date=context.reference_date,
            excluded_param_name_contains=(ConfigLoader.get_spc_sheet_oos_alert_param_exclusions() if scope == "spc" else ()),
        )
        return _alerts_cell(
            row_key,
            prod_code,
            not alerts_df.empty,
            _extract_factories(alerts_df, "factory"),
        )

    return evaluate


# ---------------------------------------------------------------------------
# SPC 趋势波动行：复用 CPK / CPM 已保存的周度预警
# ---------------------------------------------------------------------------
def _evaluate_spc_cpk_trend(prod_code: str, context: ReplayMatrixContext) -> dict[str, str]:
    return _evaluate_spc_capability(prod_code, context, metric="cpk")


def _evaluate_spc_cpm_trend(prod_code: str, context: ReplayMatrixContext) -> dict[str, str]:
    return _evaluate_spc_capability(prod_code, context, metric="cpm")


def _evaluate_spc_capability(
    prod_code: str, context: ReplayMatrixContext, *, metric: str,
) -> dict[str, str]:
    row_key, label = f"spc_{metric}_trend", metric.upper()
    loader = context.spc_cpk_loader if metric == "cpk" else context.spc_cpm_loader
    if loader is None:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, f"未配置 {label} 数据源")
    capability_df = loader(prod_code)
    if capability_df is None or capability_df.empty:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "无周期能力数据")
    normalized = normalize_latest_cpk(
        capability_df, prod_code, metric=metric,
        min_span_hours=ConfigLoader.get_spc_capability_alert_min_span_hours(),
    )
    normalized = exclude_inline_period_records(
        normalized, ConfigLoader.get_inline_data_exclusion(), as_of=pd.Timestamp(context.reference_date),
    )
    week_start, _ = previous_iso_week_range(context.reference_date)
    iso = week_start.isocalendar()
    weekly = normalized.loc[normalized["period_type"].eq("week") & normalized["period_label"].eq(f"{iso.year}-W{iso.week:02d}")]
    if weekly.empty:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, f"无上一完整周 {label} 明细")
    alerts_df = build_latest_capability_alerts(normalized, context.reference_date, metric=metric)
    if alerts_df.empty and weekly["status"].eq("无法判定").any():
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, f"上一完整周存在无法判定的 {label}")
    return _alerts_cell(
        row_key, prod_code, not alerts_df.empty, _extract_factories(alerts_df, "厂别")
    )


def build_latest_cpk_alerts(frame: pd.DataFrame, reference_date: date) -> pd.DataFrame:
    return build_latest_capability_alerts(frame, reference_date, metric="cpk")


def build_latest_capability_alerts(
    frame: pd.DataFrame, reference_date: date, *, metric: str,
) -> pd.DataFrame:
    """Read normalized local ledger records; never recalculate raw SPC capability."""
    return latest_capability_alerts(
        frame, reference_date, metric=metric, date_exclusion=ConfigLoader.get_inline_data_exclusion(),
        min_span_hours=ConfigLoader.get_spc_capability_alert_min_span_hours(),
    ).rename(
        columns={"factory": "厂别", "step_id": "站点", "param_name": "参数名称", "period_label": "超规周次", metric: f"{metric.upper()}值"}
    ).reset_index(drop=True)


# ---------------------------------------------------------------------------
# yield 单片异常行：既有 lot 超规判据 + 呈现层过滤到上一 ISO 周
# ---------------------------------------------------------------------------
def _parse_display_date(value: object) -> pd.Timestamp:
    return pd.to_datetime(str(value), format="%Y/%m/%d", errors="coerce")


def _evaluate_yield_lot_oos(prod_code: str, context: ReplayMatrixContext) -> dict[str, str]:
    row_key = "yield_lot_oos"
    if context.yield_result_loader is not None:
        return _evaluate_yield_result(row_key, prod_code, context, "lot")
    if context.yield_lot_loader is None:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "未配置 Yield 数据源")
    if context.yield_health_loader is not None:
        health = context.yield_health_loader(prod_code, row_key)
        if health["status"] != "fresh":
            return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "Yield 数据陈旧或不可用，当前状态未知")
    bundle = context.yield_lot_loader(prod_code)
    if not bundle:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "无 Lot 良率数据")
    lot_data, warning_lines = bundle
    oos_records, _ = compute_lot_oos_records(lot_data, warning_lines)
    start, end = previous_iso_week_range(context.reference_date)
    weekly_records = [
        record
        for record in oos_records
        if start <= _parse_display_date(record.get("入库时间")) < end
    ]
    return _alerts_cell(row_key, prod_code, bool(weekly_records))


# ---------------------------------------------------------------------------
# yield 趋势波动行：既有结构化探测记录非空即 alert（period 制，无 ISO 周过滤）
# ---------------------------------------------------------------------------
def _evaluate_yield_trend(prod_code: str, context: ReplayMatrixContext) -> dict[str, str]:
    row_key = "yield_trend_fluctuation"
    if context.yield_result_loader is not None:
        return _evaluate_yield_result(row_key, prod_code, context, "trend")
    if context.yield_trend_loader is None:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "未配置 Yield 数据源")
    if context.yield_health_loader is not None:
        health = context.yield_health_loader(prod_code, row_key)
        if health["status"] != "fresh":
            return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "Yield 数据陈旧或不可用，当前状态未知")
    bundle = context.yield_trend_loader(prod_code)
    if not bundle:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "无趋势数据")
    mwd_group_data, mwd_code_data = bundle
    if not mwd_group_data and not mwd_code_data:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "无趋势数据")
    records = AlertService.get_dashboard_alert_records(
        mwd_group_data or {},
        mwd_code_data or {},
    )
    return _alerts_cell(row_key, prod_code, bool(records))


def _evaluate_yield_result(
    row_key: str, prod_code: str, context: ReplayMatrixContext, kind: str,
) -> dict[str, Any]:
    result = context.yield_result_loader(prod_code, kind)
    if result.status == "ready":
        return _alerts_cell(row_key, prod_code, not result.records.empty)
    if result.status == "no_data":
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "当前周期无可用入库数据")
    # Missing/stale/failed publication is unknown, never a green no-alert result.
    return _cell(row_key, prod_code, CELL_STATE_ERROR, "预警结果暂不可用，请稍后重试。")


# ---------------------------------------------------------------------------
# qtime 单片异常行：全产品一次拉取，按 prodcode 拆分 + timekey 过滤上一 ISO 周
# ---------------------------------------------------------------------------
def _parse_qtime_timekey(values: pd.Series) -> pd.Series:
    return pd.to_datetime(
        values.astype(str).str.slice(0, 14),
        format="%Y%m%d%H%M%S",
        errors="coerce",
    )


def _evaluate_qtime_sheet_oos(prod_code: str, context: ReplayMatrixContext) -> dict[str, str]:
    row_key = "qtime_sheet_oos"
    if context.qtime_monitoring_loader is None:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "未配置 Q-Time 数据源")
    monitoring = context.get_qtime_monitoring()
    if monitoring is None:
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "无 Q-Time 数据")
    details_df, alerts_df = monitoring
    if get_data_health(details_df)["status"] != "fresh":
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "Q-Time 数据陈旧或未确认，当前状态未知")

    def _has_product(frame: pd.DataFrame) -> bool:
        return (
            isinstance(frame, pd.DataFrame)
            and not frame.empty
            and "prodcode" in frame.columns
            and bool((frame["prodcode"].astype(str) == str(prod_code)).any())
        )

    if not _has_product(details_df) and not _has_product(alerts_df):
        return _cell(row_key, prod_code, CELL_STATE_NO_DATA, "无该产品 Q-Time 数据")
    if alerts_df.empty or "timekey" not in alerts_df.columns:
        return _cell(row_key, prod_code, CELL_STATE_OK)
    start, end = previous_iso_week_range(context.reference_date)
    prod_alerts = alerts_df.loc[alerts_df["prodcode"].astype(str) == str(prod_code)]
    if prod_alerts.empty:
        return _cell(row_key, prod_code, CELL_STATE_OK)
    times = _parse_qtime_timekey(prod_alerts["timekey"])
    weekly_mask = (times >= start) & (times < end)
    weekly_alerts = prod_alerts.loc[weekly_mask]
    # shop 打标列由 load_all_product_qtime_monitoring 在 union 时写入（shop 即厂别）
    return _alerts_cell(
        row_key,
        prod_code,
        not weekly_alerts.empty,
        _extract_factories(weekly_alerts, "shop"),
    )


_REPLAY = {
    "aoi_rs_oos": _oos_evaluator(row_key="aoi_rs_oos", scope="aoi_rs",
                                 time_column="sheet_start_time", key_columns=AOI_RS_OOS_KEY_COLUMNS),
    "aoi_tt_oos": _oos_evaluator(row_key="aoi_tt_oos", scope="aoi_tt",
                                 time_column="start_time", key_columns=AOI_TT_OOS_KEY_COLUMNS),
    "spc_oos": _oos_evaluator(row_key="spc_oos", scope="spc", time_column="sheet_start_time"),
    "ctq_oos": _oos_evaluator(row_key="ctq_oos", scope="ctq", time_column="sheet_start_time"),
    "spc_cpk_trend": _evaluate_spc_cpk_trend,
    "spc_cpm_trend": _evaluate_spc_cpm_trend,
    "yield_lot_oos": _evaluate_yield_lot_oos,
    "yield_trend_fluctuation": _evaluate_yield_trend,
    "qtime_sheet_oos": _evaluate_qtime_sheet_oos,
}
