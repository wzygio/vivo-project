"""Atomic AOI trend history and product-scoped maintenance of its inline flags."""
import json
from pathlib import Path

import pandas as pd

from src.inline_domain.core.shared.density_trend_alerts import EVALUATION_VALUE_COLUMNS
from src.inline_domain.core.shared.density_trend_ledger import (
    LEDGER_SCHEMA, normalize_keys, normalize_trend_rows, reconcile_trend_history,
    trend_decision_keys, trend_flag,
)
from src.inline_domain.core.shared.oos_decoration import get_decision_sheet_name
from src.inline_domain.infrastructure.monitor.excel_alarm_store import read_cached_alarm_workbook
from src.inline_domain.infrastructure.monitor.aoi_trace_index import digest, load_day, save_day
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.core.decoration_revision import VERSION_SHEET, decision_revision, validate_decision_update
from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.infrastructure.api_workbook_cache import WorkbookVersionError
from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets


def _product_history(frames: dict, product: str) -> tuple[pd.DataFrame, dict]:
    meta = frames["__meta__"]
    selected = meta.loc[meta["product"].eq(product)]
    if len(selected) != 1:
        raise ValueError("Missing or duplicate trend metadata")
    info = selected.iloc[0].to_dict()
    raw = frames[product]
    if len(raw) != int(info["row_count"]):
        raise ValueError("Inconsistent trend row count")
    schema = int(info.get("decision_schema", 1))
    if schema == LEDGER_SCHEMA:
        history = normalize_trend_rows(raw, product)
        history["flag"] = history["flag"].map(trend_flag)
        return history, info
    if schema not in (1, 2):
        raise ValueError("Unsupported trend schema")
    # Old flags identify evaluated items, never proof that an alert occurred.
    snapshot = normalize_trend_rows(raw, product, reference_date=info["reference_date"])
    history = snapshot.loc[snapshot.is_alert].copy().reset_index(drop=True)
    keys = trend_decision_keys(history)
    if "flag" not in history:
        history["flag"] = False
    legacy = frames.get(get_decision_sheet_name(product))
    if legacy is not None and not legacy.empty:
        decisions = normalize_keys(legacy, product, keys).set_index(keys)["flag"]
        index = pd.MultiIndex.from_frame(history[keys])
        matched = index.isin(decisions.index)
        history["flag"] = history.flag.astype(object)
        history.loc[matched, "flag"] = decisions.reindex(index[matched]).to_numpy()
    history["flag"] = history.flag.map(trend_flag)
    info.update(evaluation_count=len(snapshot), evaluable_count=int(snapshot.daily_evaluable.sum()),
                row_count=len(history))
    return history, info


def _upgrades(frames: dict) -> tuple[dict, tuple[str, ...]]:
    """Convert all legacy product sheets together, keeping unrelated sheets intact."""
    if "__meta__" not in frames:
        return {}, ()
    meta = frames["__meta__"]
    updates, remove, records = {}, [], []
    for row in meta.to_dict("records"):
        product = row["product"]
        if int(row.get("decision_schema", 1)) != LEDGER_SCHEMA:
            history, row = _product_history(frames, product)
            updates[product] = history
            row["decision_schema"] = LEDGER_SCHEMA
            old = get_decision_sheet_name(product)
            if old in frames:
                remove.append(old)
        records.append(row)
    if updates:
        updates["__meta__"] = pd.DataFrame(records)
    return updates, tuple(remove)


class TrendAlertWorkbook:
    def __init__(self, path: Path, *, indicator: str | None = None,
                 trace_root: Path | None = None, reader=read_cached_alarm_workbook) -> None:
        self.path = path
        self.indicator = indicator
        self.trace_root = trace_root
        self.reader = reader

    def read(self, product: str) -> tuple[pd.DataFrame, dict] | None:
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            return None
        try:
            frames = self.reader(str(self.path.resolve()), stat.st_mtime_ns, stat.st_size)
        except WorkbookVersionError:
            # First access to a protected workbook can switch its physical view.
            stat = self.path.stat()
            frames = self.reader(str(self.path.resolve()), stat.st_mtime_ns, stat.st_size)
        if product not in frames or "__meta__" not in frames:
            return None
        return _product_history(frames, product)

    def _commit(self, updates: dict, remove: tuple[str, ...]) -> None:
        outcome = replace_workbook_sheets(self.path, updates, remove_sheets=remove)
        if not outcome.written:
            raise OSError(outcome.error or "Trend result publication failed")

    def migrate(self) -> bool:
        """Explicit maintenance, with no change to the inspection date or freshness."""
        with publication_lock(self.path):
            updates, remove = _upgrades(read_workbook_sheets(self.path, preserve_text=True))
            if not updates:
                return False
            self._commit(updates, remove)
            return True

    def has_index(self, payload: dict, meta: dict) -> bool:
        if self.trace_root is None:
            return True
        try:
            day = payload["target_date"]
            token = json.loads(meta["member_versions"])[day]
            load_day(self.trace_root, "official", payload["scope"], payload["product"], day,
                     payload["policy"], token)
            return token == digest(payload)
        except (KeyError, ValueError, TypeError, OSError):
            return False

    def save(self, product: str, evaluation: pd.DataFrame, metadata: dict) -> None:
        with publication_lock(self.path):
            frames = read_workbook_sheets(self.path, preserve_text=True)
            updates, remove = _upgrades(frames)
            frames.update(updates)
            meta = frames.get("__meta__", pd.DataFrame(columns=["product"]))
            previous = {}
            if product in frames:
                history, previous = _product_history(frames, product)
            else:
                history = pd.DataFrame(columns=[*evaluation.columns, "flag"])
            module = "aoi_rs_trend" if "rs_code" in evaluation else "aoi_tt_trend"
            saved = reconcile_trend_history(
                history, evaluation, reference_date=metadata["reference_date"],
                default_flag=ConfigLoader.get_default_decoration_flag(module),
            )
            remaining = meta.loc[~meta["product"].eq(product)]
            record = {**metadata, "row_count": len(saved), "decision_schema": LEDGER_SCHEMA}
            membership = evaluation.attrs.get("aoi_membership")
            if self.trace_root is not None:
                raw = previous.get("member_versions")
                versions = json.loads(raw) if isinstance(raw, str) and raw else {}
                day = (pd.Timestamp(metadata["reference_date"]) - pd.Timedelta(days=1)).date().isoformat()
                # The workbook is the commit marker. A partially replaced day
                # can never pass the hash in the preceding workbook generation.
                versions[day] = (save_day(self.trace_root, "official", membership)
                                 if membership is not None else "")
                record["member_versions"] = json.dumps(
                    {key: versions[key] for key in sorted(versions)[-56:]}, separators=(",", ":")
                )
            updates["__meta__"] = pd.concat([remaining, pd.DataFrame([record])], ignore_index=True)
            updates[product] = saved
            self._commit(updates, remove)

    def _ledger(self, frames: dict, product: str) -> pd.DataFrame:
        if product in frames:
            return _product_history(frames, product)[0]
        if self.indicator is None:
            raise ValueError("缺少趋势预警指标类型")
        return pd.DataFrame(columns=["prod_code", "factory", "step_id", self.indicator,
                                     *EVALUATION_VALUE_COLUMNS, "flag"])

    def download(self, product: str) -> dict[str, pd.DataFrame]:
        ledger = self._ledger(read_workbook_sheets(self.path, preserve_text=True), product)
        revision = decision_revision(f"{self.path.name}/{product}", ledger, trend_decision_keys(ledger))
        return {"预警台账": ledger, VERSION_SHEET: pd.DataFrame({"revision": [revision]})}

    def update(self, product: str, uploaded: pd.DataFrame, *, revision: str | None = None) -> bool:
        """Accept flag changes only. All calculation and note fields come from disk."""
        with publication_lock(self.path):
            frames = read_workbook_sheets(self.path, preserve_text=True)
            updates, remove = _upgrades(frames)
            ledger = self._ledger({**frames, **updates}, product)
            keys = trend_decision_keys(ledger)
            if "flag" not in uploaded or revision is None:
                raise ValueError("请重新下载预警台账并保留版本及 flag 列")
            edits = normalize_keys(uploaded, product, keys)[[*keys, "flag"]]
            edits["flag"] = edits.flag.map(trend_flag)
            validate_decision_update(f"{self.path.name}/{product}", ledger, edits, keys, revision)
            changes = edits.set_index(keys)["flag"]
            saved = ledger.set_index(keys)
            if not changes.index.isin(saved.index).all():
                raise ValueError("包含台账中不存在的业务键")
            if saved.flag.reindex(changes.index).eq(changes).all():
                return False
            saved["flag"] = saved.flag.astype(object)
            saved.loc[changes.index, "flag"] = changes.to_numpy()
            updates[product] = saved.reset_index()[ledger.columns]
            self._commit(updates, remove)
            return True

    def signature(self) -> str:
        try:
            stat = self.path.stat()
            return f"{self.path.resolve()}:{stat.st_mtime_ns}:{stat.st_size}"
        except FileNotFoundError:
            return f"{self.path.resolve()}:missing"
