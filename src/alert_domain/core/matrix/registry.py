"""Matrix rows and display rules. Each row consumes one published selection."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
import hashlib
import json
import logging
from typing import Any, Protocol

from src.alert_domain.core.shared.results import (
    CELL_STATE_ALERT, CELL_STATE_ERROR, CELL_STATE_NO_DATA, CELL_STATE_OK, UNAVAILABLE, VALID_CELL_STATES,
)
from src.shared_kernel.core.alert_visibility import CAPABILITY_DISPLAY_NAMES, DISPLAY_NAMES

logger = logging.getLogger(__name__)
_PREVIOUS_WEEK_SCOPE = "上一 ISO 周"


class MatrixInputs(Protocol):
    reference_date: date

    def alert_result_loader(self, row_key: str, product: str, reference_date: date) -> dict: ...


@dataclass(frozen=True)
class AlertMatrixRow:
    """矩阵行声明：显示信息 + 单元格 evaluator（(prod_code, context) -> cell dict）。

    ``supports_factory_filter``：该行预警记录是否携带厂别信息（矩阵厂别筛选做
    客户端单元格切片）；False 的行（yield 两行）在厂别筛选时保持原状态。
    """

    row_key: str
    display_name: str
    module_group: str
    time_scope: str
    evaluator: Callable[[str, MatrixInputs], dict[str, Any]]
    supports_factory_filter: bool = True


def matrix_cell(
    row_key: str,
    prod_code: str,
    state: str,
    message: str = "",
    alert_factories: Iterable[str] = (),
) -> dict[str, Any]:
    return {
        "state": state,
        "detail_key": f"{row_key}|{prod_code}",
        "message": message,
        # 有预警记录涉及的厂别列表（排序去重）；非 alert 态或无厂别信息时为空
        "alert_factories": list(alert_factories),
    }


def _published_row(
    row_key: str, display_name: str, group: str, scope: str = _PREVIOUS_WEEK_SCOPE,
    *, supports_factory_filter: bool = True,
) -> AlertMatrixRow:
    def evaluate(product: str, context: MatrixInputs) -> dict:
        try:
            result = context.alert_result_loader(row_key, product, context.reference_date)
            if result["state"] not in VALID_CELL_STATES:
                raise ValueError("Invalid matrix state")
            return matrix_cell(
                row_key, product, result["state"], result.get("message", ""),
                result.get("alert_factories", ()),
            )
        except Exception as exc:
            logger.warning("Matrix selection failed row=%s product=%s type=%s",
                           row_key, product, type(exc).__name__)
            return matrix_cell(row_key, product, CELL_STATE_ERROR, UNAVAILABLE)

    return AlertMatrixRow(row_key, display_name, group, scope, evaluate, supports_factory_filter)


MATRIX_ROWS = (
    _published_row("aoi_rs_oos", DISPLAY_NAMES["AOI_RS"], "aoi_rs"),
    _published_row("aoi_tt_oos", DISPLAY_NAMES["AOI_TT"], "aoi_tt"),
    _published_row("spc_oos", DISPLAY_NAMES["SPC"], "spc"),
    _published_row("spc_cpk_trend", CAPABILITY_DISPLAY_NAMES["CPK"], "spc"),
    _published_row("spc_cpm_trend", CAPABILITY_DISPLAY_NAMES["CPM"], "spc"),
    _published_row("ctq_oos", DISPLAY_NAMES["CTQ"], "ctq"),
    _published_row("yield_lot_oos", DISPLAY_NAMES["Yield"], "yield", supports_factory_filter=False),
    _published_row("yield_trend_fluctuation", "Yield 趋势波动", "yield", "月/周环比（period 制）",
                   supports_factory_filter=False),
    _published_row("qtime_sheet_oos", DISPLAY_NAMES["Q-Time"], "qtime"),
    _published_row("ijp_aa_oos", "IJP AA区超规", "ijp", supports_factory_filter=False),
    _published_row("ijp_hole_oos", "IJP 孔区超规", "ijp", supports_factory_filter=False),
    _published_row("parts_oos", "关键备件超规", "parts", "当前备件状态"),
    _published_row("iqc_evaporation_ng", "IQC 蒸镀材料NG", "iqc", supports_factory_filter=False),
    _published_row("iqc_lifetime_oos", "IQC 寿命规格预警", "iqc", "当前寿命测试结果", supports_factory_filter=False),
)
MATRIX_ROW_MAP = {row.row_key: row for row in MATRIX_ROWS}


def get_alert_matrix_week_start(reference_date: date | None = None) -> date:
    reference = reference_date or date.today()
    return reference - timedelta(days=reference.weekday())


def effective_cell_state(
    row: Mapping[str, Any],
    cell: Mapping[str, Any],
    selected_factories: set[str],
) -> str:
    """厂别客户端切片：alert 单元格 = 选中厂别与 alert_factories 交集非空。

    不支持厂别细分的行（``factory_filter_supported=False``）或无厂别信息的
    单元格（旧缓存 payload / 记录缺列）保持原状态。
    """
    state = str(cell.get("state", CELL_STATE_ERROR))
    # 展示口径：后台 no_data 原值保留，前端统一视作达标。
    if state == CELL_STATE_NO_DATA:
        return CELL_STATE_OK
    if state != CELL_STATE_ALERT or not row.get("factory_filter_supported", True):
        return state
    alert_factories = {
        str(factory).strip().upper() for factory in cell.get("alert_factories", [])
    }
    if not alert_factories:
        return state
    return CELL_STATE_ALERT if alert_factories & selected_factories else CELL_STATE_OK


def build_alert_matrix_signature(
    *, products: Sequence[str], components: Mapping[str, Any],
) -> str:
    """Keep the deterministic digest compatible with previously saved daily cells."""
    payload_text = json.dumps(
        {"products": list(products), "components": components},
        sort_keys=True,
        default=str,
        ensure_ascii=False,
    )
    return hashlib.sha256(payload_text.encode("utf-8")).hexdigest()
