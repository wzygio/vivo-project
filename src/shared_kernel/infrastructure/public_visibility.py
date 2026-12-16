"""Shared read-only visibility policy for public quality queries."""

from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.core.alert_visibility import (
    DISPLAY_NAMES,
    CAPABILITY_DISPLAY_NAMES,
    parse_matrix_config,
)
from src.shared_kernel.infrastructure.api_workbook_cache import BoundedWorkbookCache

__all__ = ["CAPABILITY_DISPLAY_NAMES", "DISPLAY_NAMES", "hidden_row", "read_switches"]


def read_switches(reader: BoundedWorkbookCache) -> dict:
    """Capture one set of public visibility decisions for a batch of scopes."""
    path = ConfigLoader.get_compliance_config_path()
    stat = path.stat()
    frames = reader(str(path.resolve()), stat.st_mtime_ns, stat.st_size)
    return parse_matrix_config(frames["全指标预警看板"])


def hidden_row(reader: BoundedWorkbookCache, display_name: str, product: str) -> bool:
    switches = read_switches(reader)
    key = (display_name, product)
    if key not in switches:
        raise ValueError("Public policy unavailable")
    return switches[key] is not False
