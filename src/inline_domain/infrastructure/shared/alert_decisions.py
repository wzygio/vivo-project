"""Product-scoped flag maintenance shared by Inline alarm workbooks."""
from pathlib import Path

import pandas as pd

from src.inline_domain.core.aoi_tt.alert_points import normalize_tt_ledger
from src.inline_domain.core.shared.aoi_ledger import product_history
from src.inline_domain.core.shared.oos_decoration import (
    _normalize_flag_action, _normalize_key_columns, get_decision_sheet_name,
)
from src.shared_kernel.core.decoration_flags import parse_decoration_flag
from src.shared_kernel.core.decoration_revision import VERSION_SHEET, decision_revision, validate_decision_update
from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets


def normalize_decision_keys(frame: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    result = _normalize_key_columns(normalize_tt_ledger(frame, keys), keys)
    if "target_date" in keys:
        result["target_date"] = result["target_date"].map(lambda value: pd.Timestamp(value).date().isoformat())
    return result


def history_rows(frames: dict, product: str, keys: list[str], default: bool) -> pd.DataFrame:
    return product_history(
        frames.get(product, pd.DataFrame()), frames.get(get_decision_sheet_name(product)), keys, default=default,
    )


def decision_rows(frames: dict, product: str, keys: list[str], default: bool) -> pd.DataFrame:
    return history_rows(frames, product, keys, default)[[*keys, "flag"]].copy()


class AlertDecisionWorkbook:
    def __init__(self, path: Path, keys: list[str], *, default: bool):
        self.path, self.keys, self.default = path, keys, default

    def download(self, product: str) -> dict[str, pd.DataFrame]:
        frames = read_workbook_sheets(self.path, preserve_text=True)
        detail = history_rows(frames, product, self.keys, self.default)
        revision = decision_revision(f"{self.path.name}/{product}", detail, self.keys)
        return {"决策台账": detail, VERSION_SHEET: pd.DataFrame({"revision": [revision]})}

    def update(self, product: str, uploaded: pd.DataFrame, *, revision: str | None = None) -> bool:
        keys = self.keys
        required = [*keys, "flag"]
        if not uploaded.columns.is_unique or set(required) - set(uploaded):
            raise ValueError("请保留下载表的业务键与 flag 列")
        changes = normalize_decision_keys(uploaded[required], keys)
        if changes.duplicated(keys).any() or not changes["prod_code"].eq(product).all():
            raise ValueError("产品不匹配或业务键重复")
        changes["flag"] = changes["flag"].map(parse_decoration_flag)
        with publication_lock(self.path):
            frames = read_workbook_sheets(self.path, preserve_text=True)
            detail = history_rows(frames, product, keys, self.default)
            ledger = detail[required].copy()
            validate_decision_update(f"{self.path.name}/{product}", ledger, changes, keys, revision)
            ledger = ledger.set_index(keys)
            updates = changes.set_index(keys)["flag"]
            if not updates.index.isin(ledger.index).all():
                raise ValueError("包含台账中不存在的业务键")
            if updates.empty or ledger["flag"].reindex(updates.index).map(_normalize_flag_action).eq(updates).all():
                return False
            ledger["flag"] = ledger["flag"].astype(object)
            ledger.loc[updates.index, "flag"] = updates.to_numpy()
            detail["flag"] = ledger["flag"].to_numpy()
            outcome = replace_workbook_sheets(
                self.path, {product: detail}, remove_sheets=(get_decision_sheet_name(product),),
            )
            if not outcome.written:
                raise OSError(outcome.error or "预警决策写入失败")
            return True
