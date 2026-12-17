"""Read-only adapter for Q-Time decisions written before inline history."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from src.indicator_domain.application.qtime.decoration_service import (
    DECISION_SHEET_NAME,
)
from src.indicator_domain.application.qtime.errors import QTimeDecorationAccessError
from src.indicator_domain.core.qtime.decoration import (
    DECISION_COLUMNS,
    QTIME_KEY_COLUMNS,
    normalize_qtime_flag,
)
from src.indicator_domain.infrastructure.qtime.alert_workbook import read_qtime_alert_workbook

SAFE_DECORATION_ERROR = "Q-Time 修饰工作簿读写失败，请关闭 Excel 后重试。"
LEGACY_SIGNATURE_SHEET = "__legacy_policy"


class QTimeDecorationRepository:
    def __init__(self, decoration_path: Path, *, workbook_reader=None) -> None:
        self._decoration_path = Path(decoration_path)
        self._reader = workbook_reader or read_qtime_alert_workbook

    @property
    def decoration_path(self) -> Path:
        return self._decoration_path

    def load_decisions(self) -> pd.DataFrame:
        try:
            stat = self._decoration_path.stat()
            sheets = self._reader(str(self._decoration_path.resolve()), stat.st_mtime_ns, stat.st_size)
            frame = sheets[DECISION_SHEET_NAME]
        except FileNotFoundError:
            return pd.DataFrame(columns=DECISION_COLUMNS)
        except Exception as exc:
            raise QTimeDecorationAccessError(SAFE_DECORATION_ERROR) from exc
        if not set(DECISION_COLUMNS) <= set(frame):
            raise QTimeDecorationAccessError(SAFE_DECORATION_ERROR)
        result = frame[DECISION_COLUMNS].copy()
        for column in QTIME_KEY_COLUMNS:
            result[column] = result[column].fillna("").astype(str).str.strip()
        if result[QTIME_KEY_COLUMNS].eq("").any().any() or result.duplicated(QTIME_KEY_COLUMNS).any():
            raise QTimeDecorationAccessError(SAFE_DECORATION_ERROR)
        result["flag"] = result["flag"].map(normalize_qtime_flag)
        return result

    def legacy_file_version(self) -> tuple[int, int] | None:
        try:
            stat = self._decoration_path.stat()
        except FileNotFoundError:
            return None
        existing = self._reader(str(self._decoration_path.resolve()), stat.st_mtime_ns, stat.st_size)
        header = existing.get(LEGACY_SIGNATURE_SHEET)
        if header is None:
            return None
        mtime, size = str(header["version"].item()).split(":")
        return int(mtime), int(size)
