"""自动预警矩阵 E2E 的隔离 Streamlit harness（Playwright 用，不触 DB/生产文件）。

两种模式（st.query_params["mode"]）：

- 默认（矩阵交互）：模拟发布结果经过实际矩阵服务（2 产品 × 14 行），详情 loader
  经 ``render_alert_matrix_detail(loaders=...)`` 注入假实现，避免触库；
  覆盖四态渲染、点击 🔴 懒加载详情、点击非 🔴 说明文案。
- ``?mode=cache``：真实单元格缓存 + 假 context，展示首个单元格的计算令牌；
  刷新按钮仅推进该单元格测试 revision，普通 rerun 保持令牌不变。
"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pandas as pd
import streamlit as st

project_root = Path(__file__).resolve().parents[3]
for import_path in (project_root, project_root / "src"):
    path_text = str(import_path)
    if path_text not in sys.path:
        sys.path.insert(0, path_text)

from app.sections.alert_domain.matrix.alert_matrix import render_alert_matrix_section
from app.sections.alert_domain.matrix.alert_matrix_detail import (
    render_alert_matrix_detail,
)
from app.sections.alert_domain.matrix import alert_matrix_detail
from app.sections.shared import alert_results
from src.alert_domain.application.matrix.alert_matrix_service import (
    AlertMatrixContext, build_alert_matrix_payload,
)
from src.alert_domain.core.shared.results import (
    CELL_STATE_ALERT, CELL_STATE_ERROR, CELL_STATE_NO_DATA, CELL_STATE_OK,
)
from src.shared_kernel.infrastructure import db_handler


def forbid_database(*args, **kwargs):
    raise AssertionError("Database access forbidden for matrix browser tests")


db_handler.DatabaseManager.__init__ = forbid_database
alert_results.alert_result_signature = lambda *args, **kwargs: "fixture-published"
alert_matrix_detail.get_indicator_product_revision = lambda *args: "0"

st.set_page_config(page_title="alert-matrix-e2e", layout="wide")

PRODUCTS = ["M678", "Z571"]

ALERT_CELLS = [
    ("qtime_sheet_oos", "M678"),
    ("spc_oos", "M678"),
    ("spc_cpk_trend", "M678"),
    ("yield_trend_fluctuation", "M678"),
]
NO_DATA_CELL = ("ctq_oos", "M678")
ERROR_CELL = ("yield_lot_oos", "Z571")
ERROR_MESSAGE = "修饰工作簿读取失败，请确认文件可正常打开且未被锁定"
NO_DATA_MESSAGE = "修饰工作簿不存在"


def _fixture_selection(row: str, product: str, reference: date) -> dict:
    if (row, product) == NO_DATA_CELL:
        return {"state": CELL_STATE_NO_DATA, "message": NO_DATA_MESSAGE}
    if (row, product) == ERROR_CELL:
        return {"state": CELL_STATE_ERROR, "message": ERROR_MESSAGE}
    return {"state": CELL_STATE_ALERT if (row, product) in ALERT_CELLS else CELL_STATE_OK}


def _context_factory() -> AlertMatrixContext:
    return AlertMatrixContext(date(2026, 9, 2), alert_result_loader=_fixture_selection)


def _qtime_detail_loader(prod_code: str, reference_date: date) -> dict:
    """qtime 行假详情 loader：纯 DataFrame，渲染走真实 qtime 预警中心与图像管线。"""
    alerts = pd.DataFrame(
        [
            {
                "f_step": "15500",
                "t_step": "15600",
                "step_desc": "M3_DE->M3_STR",
                "timekey": "20260826020000",
                "lot_id": "L3MY67005AA",
                "q_spec": 1.0,
                "wait_time": 1.5,
                "over_hours": 0.5,
                "prodcode": prod_code,
            }
        ]
    )
    details = pd.DataFrame(
        [
            {
                "step_desc": "M3_DE->M3_STR",
                "lot_id": "L3MY67005AA",
                "q_spec": 1.0,
                "wait_time": 1.5,
                "timekey": "20260826020000",
                "prodcode": prod_code,
            }
        ]
    )
    return {
        "kind": "qtime",
        "alerts_df": alerts,
        "details_df": details,
        "total_lots": 1,
    }


if st.query_params.get("mode") == "cache":
    # 缓存重建模式：真实 st.cache_data 包装 + 与常规模式相同的模拟发布结果
    from app.sections.alert_domain.matrix.alert_matrix_cache import (
        get_cached_alert_matrix,
    )

    payload = get_cached_alert_matrix(
        products=PRODUCTS, reference_date=date(2026, 9, 2),
        _context_factory=_context_factory,
        _signature_provider=lambda *args: "fixture-e2e-cache-sig",
        _revision_provider=lambda row, product: str(st.session_state.get("fixture_revision", 0))
        if (row, product) == ("aoi_rs_oos", "M678") else "0",
    )
    st.caption(f"matrix-stable-token: {payload['cells'][('spc_oos', 'Z571')]['computed_at']}")
    st.caption(f"matrix-build-token: {payload['cells'][('aoi_rs_oos', 'M678')]['computed_at']}")
    render_alert_matrix_section(payload)
    st.caption(f"matrix-selected: {st.session_state.get('alert_matrix_selected_cell', '')}")

    def _clear_matrix_cache() -> None:
        st.session_state["fixture_revision"] = st.session_state.get("fixture_revision", 0) + 1

    st.button(
        "刷新缓存并重建矩阵",
        key="matrix_fixture_refresh",
        on_click=_clear_matrix_cache,
    )
else:
    payload = build_alert_matrix_payload(products=PRODUCTS, context=_context_factory())
    render_alert_matrix_section(payload)
    render_alert_matrix_detail(
        payload,
        step_desc_map=None,
        loaders={"qtime_sheet_oos": _qtime_detail_loader},
    )
