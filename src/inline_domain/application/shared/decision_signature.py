"""两阶段决策签名入口（PRD §5.4）。

阶段 1：``file_stat_signature = (mtime_ns, size)``，每次页面运行廉价读取；
阶段 2：决策内容签名 = ``compute_decision_signature(load_alert_decisions(...))``，
由 ``st.cache_data`` 以 (workbook 路径, sheet, mtime_ns, size) 为键缓存——
file_stat 未变不重读工作簿（避免普通 rerun 反复启动 Excel COM）。
AOI 按 Sheet/Lot 完整业务键读取产品明细页的 flag。
仅重写明细、未改变有效决定时，决策内容 hash 不变。

失败语义：工作簿不存在返回确定性空签名（``EMPTY_DECISION_SIGNATURE``）；
台账存在但读取失败必须把 ``AlertLedgerReadError`` 向上抛，
不得降级为空签名（否则历史用户决策会被解释为默认 True 而丢失）。
"""

from __future__ import annotations

import logging
from pathlib import Path

import streamlit as st

from src.inline_domain.core.aoi_rs.aoi_rs_decoration import AOI_RS_OOS_KEY_COLUMNS
from src.inline_domain.core.aoi_tt.alert_points import TT_POINT_KEYS
from src.inline_domain.core.shared.alert_ledger_names import OOS_WORKBOOK_NAMES
from src.inline_domain.application.shared.decorated_data import resolve_scope_decoration_path
from src.inline_domain.core.shared.oos_decoration import (
    EMPTY_DECISION_SIGNATURE,
    compute_decision_signature,
)
from src.inline_domain.application.shared.decoration_defaults import (
    load_alert_decisions,
    get_decision_file_stat,
)
from src.inline_domain.application.shared.decoration_ports import DecisionSignaturePort, DecorationResourcePort
from src.shared_kernel.config import ConfigLoader

logger = logging.getLogger(__name__)


@st.cache_data(
    show_spinner=False,
    max_entries=64,
    ttl=ConfigLoader.get_cache_ttl_seconds(),
)
def _cached_decision_signature(
    workbook_path: str,
    sheet_name: str,
    mtime_ns: int,
    size: int,
    key_columns: tuple[str, ...] | None = None,
) -> str:
    """阶段 2：决策内容签名缓存。键全部转 str/int，规避 Path 哈希差异。"""
    decisions_df = load_alert_decisions(
        product_dir=Path(workbook_path).parent,
        file_name=Path(workbook_path).name,
        sheet_name=sheet_name, key_columns=key_columns,
    )
    return compute_decision_signature(decisions_df, key_columns)


def get_decision_signature(
    workbook_path: Path | str, sheet_name: str, *,
    signature_port: DecisionSignaturePort | None = None,
    key_columns: tuple[str, ...] | None = None,
) -> str:
    """返回指定工作簿中该产品有效决定的内容签名。

    工作簿不存在 -> 确定性空签名；台账存在但读取失败 ->
    ``AlertLedgerReadError`` 上抛（页面现有 except 路径处理）。
    """
    path = Path(workbook_path)
    file_stat = (
        signature_port.get_decision_file_stat(path)
        if signature_port is not None
        else get_decision_file_stat(path)
    )
    if file_stat is None:
        return EMPTY_DECISION_SIGNATURE
    if signature_port is not None:
        # Explicit adapters bypass the process-wide workbook cache. An injected
        # memory store must never collide with another store at the same path.
        return compute_decision_signature(signature_port.load_alert_decisions(
            product_dir=path.parent, file_name=path.name, sheet_name=sheet_name, key_columns=key_columns,
        ), key_columns)
    mtime_ns, size = file_stat
    return _cached_decision_signature(str(path), str(sheet_name), mtime_ns, size, key_columns)


def get_scope_decision_signature(
    scope: str,
    prod_code: str,
    product_dir: Path | None = None,
    *,
    signature_port: DecisionSignaturePort | None = None,
    resource_port: DecorationResourcePort | None = None,
) -> str:
    """scope 便捷入口：按 scope 定位用户维护的修饰工作簿并计算决策签名。

    ``product_dir`` 为测试用显式覆盖；默认经
    ``ConfigLoader.get_domain_resource_dir("inline_domain")`` 解析到
    ``resources/inline_domain/``（与 ``prepare_decorated_data`` 的
    ``resolve_product_resource_dir`` 工作簿定位保持一致）。
    """
    normalized_scope = (scope or "").strip().lower()
    if normalized_scope not in OOS_WORKBOOK_NAMES:
        raise ValueError(f"unknown decoration scope: {scope!r}")
    workbook_path = resolve_scope_decoration_path(
        normalized_scope, product_dir, resource_port=resource_port,
    )
    signature = get_decision_signature(
        workbook_path, prod_code, signature_port=signature_port,
        key_columns={
            "aoi_tt": tuple(TT_POINT_KEYS),
            "aoi_rs": tuple(AOI_RS_OOS_KEY_COLUMNS),
        }.get(normalized_scope),
    )
    oos = ConfigLoader.get_default_decoration_flag(f"{normalized_scope}_oos")
    ooc = ConfigLoader.get_default_decoration_flag(f"{normalized_scope}_ooc")
    if oos and ooc:
        return signature
    return f"{signature}:default_flags={oos},{ooc}"
