"""Read the warning matrix without changing encrypted maintained workbooks."""
from pathlib import Path
from zipfile import BadZipFile

import pandas as pd

from src.shared_kernel.utils import excel_tools
from src.yield_domain.application.errors import YieldWarningSheetMissing


def read_warning_matrix(path: Path, sheet_name: str) -> pd.DataFrame:
    """Retain header=None semantics through the existing read-only COM fallback."""
    try:
        with pd.ExcelFile(path, engine='openpyxl') as workbook:
            if sheet_name not in workbook.sheet_names:
                raise YieldWarningSheetMissing
            matrix = workbook.parse(sheet_name, header=None, dtype=str)
            if matrix.empty:
                raise YieldWarningSheetMissing
            return matrix
    except BadZipFile:
        frame = excel_tools._read_encrypted_xlsx_via_com(path, sheet_name=sheet_name)
        if not len(frame.columns) or (frame.empty and not any(pd.notna(frame.columns))):
            raise YieldWarningSheetMissing from None
        header = pd.DataFrame([list(frame.columns)])
        body = frame.copy()
        body.columns = range(len(body.columns))
        return pd.concat([header, body], ignore_index=True).astype('string').fillna('')
