"""AOI inspection receipts contain only generation metadata, never decisions."""
from __future__ import annotations

import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import pandas as pd

from src.inline_domain.application.shared.decoration_ports import AlertLedgerWriteError
from src.inline_domain.core.shared.oos_decoration import REFRESH_META_SHEET_NAME
from src.shared_kernel.utils.excel_tools import read_workbook_sheet


def _receipt(path: Path) -> Path:
    return path.with_name(path.name + ".refresh.json")


def read_aoi_refresh(
    path: Path, sheets: dict[str, pd.DataFrame] | None = None,
) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    try:
        records = json.loads(_receipt(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        if sheets is not None:
            return sheets.get(REFRESH_META_SHEET_NAME, pd.DataFrame()).copy()
        return read_workbook_sheet(path, REFRESH_META_SHEET_NAME)
    return pd.DataFrame.from_records(records)


def write_aoi_refresh(path: Path, frame: pd.DataFrame) -> None:
    """Commit after Excel succeeds, so a failed write can't certify an inspection."""
    target = _receipt(path)
    temporary = None
    try:
        with NamedTemporaryFile(dir=target.parent, mode="w", encoding="utf-8", delete=False) as f:
            temporary = Path(f.name)
            f.write(frame.to_json(orient="records", date_format="iso"))
        os.replace(temporary, target)
    except OSError as exc:
        raise AlertLedgerWriteError(f"Cannot save AOI refresh metadata for {path}") from exc
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
