"""Pure public-state policy shared by report and HTTP presentation adapters."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pandas as pd

from src.shared_kernel.core.decoration_flags import DecorationFlag, parse_decoration_flag

ROW_COLUMN = "监控参数"
AOI_TT_ALERT_NAME = "AOI_TT Sheet/Lot 超规"
AOI_RS_ALERT_NAME = "AOI_RS Sheet/Lot 超规"


DISPLAY_NAMES = {
    "SPC": "SPC 单片异常",
    "CTQ": "CTQ 单片异常",
    "AOI_TT": AOI_TT_ALERT_NAME,
    "AOI_RS": AOI_RS_ALERT_NAME,
    "Yield": "Yield 单片异常（Lot 超规）",
    "Q-Time": "Q-Time 单片异常",
}
CAPABILITY_DISPLAY_NAMES = {
    "CPK": "SPC 趋势波动（CPK）",
    "CPM": "SPC 趋势波动（CPM）",
}


def matrix_row_names(frame: pd.DataFrame) -> pd.Series:
    """Resolve old visibility decisions before checking for duplicate rows."""
    return frame[ROW_COLUMN].astype("string").str.strip().replace(
        {"AOI_RS 单片异常": AOI_RS_ALERT_NAME, "AOI_TT 单片异常": AOI_TT_ALERT_NAME}
    )


def parse_matrix_config(frame: pd.DataFrame) -> dict[tuple[str, str], DecorationFlag]:
    """Parse explicit True/False/Delete cells; nonempty text is never implicitly true."""
    if ROW_COLUMN not in frame or frame.columns.duplicated().any():
        raise ValueError("修饰配置应为监控参数 × 产品矩阵，不能使用旧四维规则表")
    frame = frame.dropna(how="all").copy()
    names = matrix_row_names(frame)
    if names.isna().any() or names.eq("").any() or names.duplicated().any():
        raise ValueError("修饰配置的监控参数不得为空或重复")
    switches = {}
    for index, name in names.items():
        for product in frame.columns:
            if product == ROW_COLUMN:
                continue
            value = str(frame.at[index, product]).strip().lower()
            if value not in ("true", "false", "delete"):
                raise ValueError(f"{name} × {product} 只能填写 True、False 或 Delete")
            switches[(str(name), str(product))] = parse_decoration_flag(value)
    return switches


def apply_matrix_compliance(payload: Mapping[str, Any], switches: Mapping) -> dict:
    """Project copied cells after calculation without changing source/cache data."""
    names = {row["row_key"]: row["display_name"] for row in payload.get("rows", [])}
    cells = {}
    for (row_key, product), cell in payload.get("cells", {}).items():
        action = switches.get((names.get(row_key), product), False)
        if action == "Delete":
            continue
        if action is True:
            cells[(row_key, product)] = {**cell, "state": "ok", "message": ""}
        else:
            cells[(row_key, product)] = dict(cell)
    return {**payload, "cells": cells}
