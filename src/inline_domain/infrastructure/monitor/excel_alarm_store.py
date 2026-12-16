"""Read-only, workbook-granularity cache for generated monitor Excel inputs."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from pathlib import Path
from typing import Mapping

import pandas as pd

from src.inline_domain.core.aoi_tt.alert_points import normalize_tt_identity
from src.inline_domain.core.shared.aoi_ledger import current_aoi_detail
from src.inline_domain.infrastructure.shared.aoi_refresh import read_aoi_refresh
from src.shared_kernel.utils import excel_tools
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.alert_input_cache import cached_workbook
from src.inline_domain.core.monitor.excel_contract import ExcelAlarmReadError
from src.inline_domain.infrastructure.shared.date_exclusion import apply_inline_date_exclusion


@cached_workbook(max_entries=32, ttl=ConfigLoader.get_cache_ttl_seconds())
def read_cached_alarm_workbook(
    path: str, mtime_ns: int, size: int
) -> dict[str, pd.DataFrame]:
    """Only native frames enter the cache; no COM objects or business results."""
    workbook = Path(path)
    try:
        return pd.read_excel(workbook, sheet_name=None, dtype=object)
    except Exception:
        try:
            return excel_tools._read_all_sheets_via_com(workbook)
        except Exception as exc:
            raise ExcelAlarmReadError(
                f"Unable to read generated alarm workbook: {workbook.name}"
            ) from exc


def clear_excel_alarm_cache() -> None:
    read_cached_alarm_workbook.clear()


def clear_alarm_workbook_cache(path: Path | str) -> None:
    """Invalidate only this workbook's current cache entry."""
    workbook = Path(path).resolve()
    try:
        stat = workbook.stat()
    except FileNotFoundError:
        return
    read_cached_alarm_workbook.clear(str(workbook), stat.st_mtime_ns, stat.st_size)


class ExcelAlarmStore:
    """Missing files/sheets are explicit, not an authoritative zero result."""

    def __init__(
        self,
        file_paths: Mapping[str, Path | str],
        *,
        workbook_reader: Callable[[str, int, int], dict[str, pd.DataFrame]] | None = None,
    ) -> None:
        self.file_paths = {scope: Path(path) for scope, path in file_paths.items()}
        self._workbook_reader = workbook_reader or read_cached_alarm_workbook

    def source_path(self, scope: str) -> Path:
        return self.file_paths[scope]

    def read(self, scope: str, product: str) -> dict | None:
        path = self.source_path(scope)
        try:
            stat = path.stat()
        except FileNotFoundError:
            return None
        sheets = self._workbook_reader(str(path.resolve()), stat.st_mtime_ns, stat.st_size)
        if product not in sheets:
            return None
        frame = sheets[product].copy()
        frame.columns = [str(column).strip() for column in frame.columns]
        from src.inline_domain.core.shared.oos_decoration import get_decision_sheet_name
        from src.inline_domain.infrastructure.shared.alert_decisions import decision_rows
        from src.inline_domain.infrastructure.shared.oos_history_store import OosHistoryStore
        if scope == "aoi_tt":
            frame = normalize_tt_identity(frame)
        aoi = scope in {"aoi_tt", "aoi_rs"}
        if aoi:
            frame = current_aoi_detail(frame)
        elif not frame.empty and get_decision_sheet_name(product) in sheets:
            keys = list(OosHistoryStore.contract_for(scope).key_columns)
            latest = decision_rows(sheets, product, keys, True).set_index(keys)["flag"]
            current_keys = pd.MultiIndex.from_frame(frame[keys].astype(str))
            frame["flag"] = latest.reindex(current_keys).to_numpy()
        if not frame.empty and "prod_code" in frame and not frame["prod_code"].astype(str).str.strip().eq(product).all():
            raise ExcelAlarmReadError(f"{scope}/{product}: product sheet contains another product")
        time_column = "start_time" if scope == "aoi_tt" else "sheet_start_time"
        if not frame.empty and time_column in frame:
            timestamps = pd.to_datetime(frame[time_column], errors='coerce')
            if isinstance(timestamps.dtype, pd.DatetimeTZDtype):
                # Published display dates and exclusion dates are Shanghai dates.
                # Normalize before the exclusion adapter drops timezone metadata.
                frame[time_column] = timestamps.dt.tz_convert('Asia/Shanghai').dt.tz_localize(None)
        try:
            frame = apply_inline_date_exclusion(
                frame, time_column=time_column,
            )
        except ValueError as exc:
            raise ExcelAlarmReadError(f"{scope}/{product}: {exc}") from exc
        return {
            "frame": frame,
            "refresh_meta": read_aoi_refresh(path, sheets) if aoi else sheets.get("__refresh_meta__", pd.DataFrame()).copy(),
        }

    def source_signature(self, products: list[str], scopes: list[str]) -> str:
        parts = [",".join(sorted(set(products)))]
        for scope in sorted(set(scopes)):
            path = self.source_path(scope).resolve()
            try:
                stat = path.stat()
                parts.append(f"{scope}:{path}:{stat.st_mtime_ns}:{stat.st_size}")
            except FileNotFoundError:
                parts.append(f"{scope}:{path}:missing")
        return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
