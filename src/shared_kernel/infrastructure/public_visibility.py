"""Shared read-only visibility policy for public quality queries."""

from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.core.alert_visibility import (
    AOI_RS_ALERT_NAME,
    AOI_TT_ALERT_NAME,
    parse_matrix_config,
)
from src.shared_kernel.infrastructure.api_workbook_cache import BoundedWorkbookCache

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


def hidden_row(reader: BoundedWorkbookCache, display_name: str, product: str) -> bool:
    path = ConfigLoader.get_compliance_config_path()
    stat = path.stat()
    frames = reader(str(path.resolve()), stat.st_mtime_ns, stat.st_size)
    switches = parse_matrix_config(frames["全指标预警看板"])
    key = (display_name, product)
    if key not in switches:
        raise ValueError("Public policy unavailable")
    return switches[key] is not False
