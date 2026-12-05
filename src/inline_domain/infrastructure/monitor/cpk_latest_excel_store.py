"""Cached, read-only access to product CPK sheets (never CPM sheets)."""
from pathlib import Path
from collections.abc import Callable

import pandas as pd

from src.inline_domain.core.aoi_tt.stations import PARAM_CLASSIFICATION_SIGNATURE, aoi_tt_station_mask
from src.inline_domain.core.monitor.cpk_latest import normalize_latest_cpk
from src.inline_domain.core.spc.cpk_decoration import CPK_KEY_COLUMNS
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.infrastructure.monitor.excel_alarm_store import read_cached_alarm_workbook


class CpkLatestExcelStore:
    metric = "cpk"
    sheet_suffix = ""

    def __init__(self, path: Path | str, *, workbook_reader: Callable | None = None,
                 strict_empty: bool = False, require_workbook: bool = False) -> None:
        self.path = Path(path)
        self._workbook_reader = workbook_reader or read_cached_alarm_workbook
        self._strict_empty = strict_empty
        self._require_workbook = require_workbook

    def source_updated_at(self) -> str | None:
        try:
            timestamp = self.path.stat().st_mtime
        except FileNotFoundError:
            return None
        return str(pd.Timestamp(timestamp, unit="s", tz="UTC").tz_convert("Asia/Shanghai"))

    def source_signature(self) -> str:
        try:
            stat = self.path.stat()
            return (
                f"{self.path.resolve()}:{stat.st_mtime_ns}:{stat.st_size}"
                f":{PARAM_CLASSIFICATION_SIGNATURE}:{ConfigLoader.get_aoi_tt_station_suffixes()!r}"
                f":weekly_span_hours={ConfigLoader.get_spc_capability_alert_min_span_hours()}"
            )
        except FileNotFoundError:
            return f"{self.path.resolve()}:missing"

    def read_product(self, product: str) -> pd.DataFrame | None:
        """With require_workbook enabled, None means a readable workbook lacks the sheet."""
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            if self._require_workbook:
                raise
            return None
        sheets = self._workbook_reader(str(self.path.resolve()), stat.st_mtime_ns, stat.st_size)
        sheet_name = f"{product}{self.sheet_suffix}"
        if sheet_name not in sheets:
            return None
        frame = sheets[sheet_name].copy()
        frame.columns = [str(column).strip() for column in frame.columns]
        if self._strict_empty:
            required = {*CPK_KEY_COLUMNS, f"{self.metric}_corrected", "flag", "period_start", "period_end"}
            if frame.columns.duplicated().any():
                raise ValueError(f"{product} {self.metric.upper()} 明细列重复")
            if missing := required - set(frame.columns):
                raise ValueError(f"{product} {self.metric.upper()} 明细缺少列: {sorted(missing)}")
        records = normalize_latest_cpk(
            frame, product, metric=self.metric,
            min_span_hours=ConfigLoader.get_spc_capability_alert_min_span_hours(),
        )
        tt_station = aoi_tt_station_mask(records["step_id"], ConfigLoader.get_aoi_tt_station_suffixes())
        return records.loc[~tt_station].reset_index(drop=True)
