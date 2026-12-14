"""Config-backed locations for Inline domain resource files."""

from __future__ import annotations

from pathlib import Path

from src.inline_domain.core.shared.alert_ledger_names import SCOPE_RESOURCE_KEYS
from src.shared_kernel.config import ConfigLoader

MONITOR_SUMMARY_FILE_NAME = "北极星报警率汇总.xlsx"


def scope_decoration_path(scope: str, alarm_type: str = "oos") -> Path:
    normalized_scope = str(scope).strip().lower()
    normalized_alarm = str(alarm_type).strip().lower()
    key = SCOPE_RESOURCE_KEYS[normalized_scope][normalized_alarm]
    return ConfigLoader.get_domain_resource_path("inline_domain", key, f"{key}.xlsx")


def scope_resource_dir(scope: str, alarm_type: str = "oos") -> Path:
    return scope_decoration_path(scope, alarm_type).parent


def decision_workbook_paths(alarm_type: str = "oos") -> dict[str, Path]:
    return {scope: scope_decoration_path(scope, alarm_type) for scope in SCOPE_RESOURCE_KEYS}


def monitor_summary_workbook_path(resource_dir: Path | None = None) -> Path:
    """Resolve the alarm-rate workbook, independent of capability summaries."""
    if resource_dir is not None:
        return Path(resource_dir) / "monitor" / MONITOR_SUMMARY_FILE_NAME
    return ConfigLoader.get_domain_resource_path(
        "inline_domain",
        "monitor_summary_workbook",
        f"monitor/{MONITOR_SUMMARY_FILE_NAME}",
    )


def capability_summary_workbook_path(metric: str, resource_dir: Path | None = None) -> Path:
    """Resolve each capability's independently maintained summary workbook."""
    if metric not in {"cpk", "cpm"}:
        raise ValueError(f"Unsupported capability metric: {metric}")
    filename = f"北极星{metric.upper()}汇总.xlsx"
    if resource_dir is not None:
        return Path(resource_dir) / "monitor" / filename
    return ConfigLoader.get_domain_resource_path(
        "inline_domain", f"{metric}_summary_workbook", f"monitor/{filename}",
    )
