"""Atomic per-shop Q-Time result publication, independent from raw source snapshots."""

from __future__ import annotations

import json
from pathlib import Path
from collections.abc import Callable
from zipfile import BadZipFile

import pandas as pd

from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.alert_input_cache import cached_workbook
from src.shared_kernel.core.alert_history import merge_alert_coverage, refresh_alert_history
from src.shared_kernel.core.decoration_revision import validate_decision_update
from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.utils.excel_tools import read_workbook_sheets, replace_workbook_sheets
from src.indicator_domain.application.qtime.alert_results import QTIME_PUBLISHED_COLUMNS, QTIME_METADATA_COLUMNS, QTIME_SHOPS
from src.indicator_domain.application.qtime.errors import QTimeDecorationAccessError
from src.indicator_domain.core.qtime.decoration import DECISION_COLUMNS, QTIME_KEY_COLUMNS

WorkbookReader = Callable[[str, int, int], dict[str, pd.DataFrame]]
UNASSIGNED_HISTORY = "alerts_unassigned"


def _normalize_keys(frame: pd.DataFrame) -> pd.DataFrame:
    result = frame.copy()
    for column in QTIME_KEY_COLUMNS:
        result[column] = result[column].fillna("").astype(str).str.strip()
    if result[QTIME_KEY_COLUMNS].eq("").any().any():
        raise ValueError("Q-Time history requires a complete business key")
    return result


def _history_decisions(sheets: dict[str, pd.DataFrame]) -> pd.DataFrame:
    rows = [frame[DECISION_COLUMNS] for name, frame in sheets.items()
            if name in {UNASSIGNED_HISTORY, *(f"alerts_{shop}" for shop in QTIME_SHOPS)}
            and "flag" in frame]
    source = pd.concat(rows, ignore_index=True) if rows else pd.DataFrame(columns=DECISION_COLUMNS)
    if any(_normalize_keys(frame).duplicated(QTIME_KEY_COLUMNS).any() for frame in rows):
        raise ValueError("Duplicate Q-Time history identity within shop")
    source = _normalize_keys(source).drop_duplicates()
    if source.duplicated(QTIME_KEY_COLUMNS).any():
        raise ValueError("Duplicate Q-Time history identity")
    return source


def _empty_tables() -> dict[str, pd.DataFrame]:
    sheets = {"__meta__": pd.DataFrame(columns=QTIME_METADATA_COLUMNS)}
    for shop in QTIME_SHOPS:
        sheets[f"alerts_{shop}"] = pd.DataFrame(columns=QTIME_PUBLISHED_COLUMNS)
        sheets[f"products_{shop}"] = pd.DataFrame(columns=["prodcode", "step_desc", "lot_id", "timekey"])
    return sheets


def _table_repairs(
    existing: dict[str, pd.DataFrame], templates: dict[str, pd.DataFrame],
) -> dict[str, pd.DataFrame]:
    updates: dict[str, pd.DataFrame] = {}
    for name, template in templates.items():
        frame = existing.get(name)
        if frame is None:
            updates[name] = template
        elif frame.empty and set(template) - set(frame):
            # Keep additional headers in an existing empty table.
            columns = [*frame.columns, *(column for column in template if column not in frame)]
            updates[name] = frame.reindex(columns=columns)
    return updates


@cached_workbook(max_entries=16, ttl=ConfigLoader.get_cache_ttl_seconds())
def read_qtime_alert_workbook(path: str, mtime_ns: int, size: int) -> dict[str, pd.DataFrame]:
    try:
        return pd.read_excel(path, sheet_name=None, engine="openpyxl", dtype=object)
    except (BadZipFile, OSError, ValueError):
        return read_workbook_sheets(Path(path))


class QTimeAlertWorkbook:
    def __init__(self, path: Path, *, workbook_reader: WorkbookReader | None = None,
                 legacy_decision_path: Path | None = None) -> None:
        self.path = path
        self.workbook_reader = workbook_reader or read_qtime_alert_workbook
        self.legacy_decision_path = legacy_decision_path

    def uses_legacy_layout(self, sheets: dict[str, pd.DataFrame] | None = None) -> bool:
        if self.legacy_decision_path is None or not self.legacy_decision_path.is_file():
            return False
        if sheets is None:
            sheets = self.read() or {}
        metadata = sheets.get("__meta__", pd.DataFrame())
        if UNASSIGNED_HISTORY in sheets:
            return False
        return "decision_schema" not in metadata or not metadata["decision_schema"].eq(3).any()

    @property
    def decoration_path(self) -> Path:
        return self.path

    def load_decisions(self) -> pd.DataFrame:
        try:
            sheets = self.read() or {}
            return _history_decisions({**sheets, **self._legacy_updates(sheets)})
        except (OSError, ValueError, KeyError) as exc:
            raise QTimeDecorationAccessError("Q-Time 工作簿中的历史标记无法读取。") from exc

    def save_decisions(self, decisions: pd.DataFrame, *, revision: str | None = None) -> None:
        with publication_lock(self.path):
            sheets = self.read() or {}
            updates = self._legacy_updates(sheets)
            sheets = {**sheets, **updates}
            current = _history_decisions(sheets)
            edits = _normalize_keys(decisions)
            validate_decision_update("qtime", current, edits, QTIME_KEY_COLUMNS, revision)
            known = pd.MultiIndex.from_frame(current[QTIME_KEY_COLUMNS])
            edits = edits.set_index(QTIME_KEY_COLUMNS)["flag"]
            if not edits.index.isin(known).all():
                raise ValueError("上传表包含未知的 Q-Time 预警业务键。")
            for name in [*(f"alerts_{shop}" for shop in QTIME_SHOPS), UNASSIGNED_HISTORY]:
                if name not in sheets:
                    continue
                frame = _normalize_keys(sheets[name])
                keys = pd.MultiIndex.from_frame(frame[QTIME_KEY_COLUMNS])
                selected = keys.isin(edits.index)
                if selected.any():
                    frame["flag"] = frame["flag"].astype(object)
                    frame.loc[selected, "flag"] = edits.reindex(keys[selected]).to_numpy()
                    updates[name] = frame
            if updates:
                self._write(updates)

    def migrate_decisions(self, decisions: pd.DataFrame) -> bool:
        """Move old Flag values onto facts, preserving keys with no saved facts."""
        with publication_lock(self.path):
            sheets = self.read()
            if sheets is None:
                raise ValueError("Q-Time publication workbook is missing")
            updates = self._migration_updates(sheets, decisions)
            if not updates:
                return False
            self._write(updates)
            return True

    def _legacy_updates(self, sheets: dict) -> dict:
        if not self.uses_legacy_layout(sheets):
            return {}
        from src.indicator_domain.infrastructure.qtime.decoration_repository import QTimeDecorationRepository

        decisions = QTimeDecorationRepository(self.legacy_decision_path).load_decisions()
        return self._migration_updates(sheets, decisions)

    @staticmethod
    def _migration_updates(sheets: dict, decisions: pd.DataFrame) -> dict:
        meta = sheets.get("__meta__", _empty_tables()["__meta__"]).copy()
        if not meta.empty and "decision_schema" in meta and meta["decision_schema"].eq(3).all():
            return {}
        edits = _normalize_keys(decisions).set_index(QTIME_KEY_COLUMNS)["flag"]
        if edits.index.has_duplicates:
            raise ValueError("Duplicate legacy Q-Time decisions")
        updates = _table_repairs(sheets, _empty_tables())
        if "candidate_count" not in meta:
            meta["candidate_count"] = meta.get("alert_count", 0)
        observed = []
        for shop in QTIME_SHOPS:
            name = f"alerts_{shop}"
            saved = sheets.get(name)
            if saved is None:
                existing = meta.loc[meta["shop"].eq(shop)]
                if not existing.empty and int(existing.iloc[0].get("candidate_count", existing.iloc[0]["alert_count"])) > 0:
                    raise ValueError("Missing Q-Time factory history")
                saved = updates[name]
            frame = _normalize_keys(saved)
            keys = pd.MultiIndex.from_frame(frame[QTIME_KEY_COLUMNS])
            observed.extend(keys)
            flags = edits.reindex(keys)
            flags.index = frame.index
            previous = frame.get("flag", pd.Series(
                ConfigLoader.get_default_decoration_flag("qtime_oos"), index=frame.index,
            ))
            updates[name] = frame.assign(flag=flags.where(flags.notna(), previous))
            meta.loc[meta["shop"].eq(shop), "candidate_count"] = len(frame)
        known = set(observed)
        leftover = edits.loc[[key not in known for key in edits.index]].reset_index()
        if not leftover.empty:
            updates[UNASSIGNED_HISTORY] = leftover.reindex(columns=QTIME_PUBLISHED_COLUMNS)
        meta["coverage_windows"] = [
            json.dumps([[pd.Timestamp(value).date().isoformat() for value in
                         (row.coverage_start, row.coverage_end)]])
            for row in meta.itertuples()
        ]
        updates["__meta__"] = meta.assign(decision_schema=3)
        return updates

    def _write(self, sheets: dict[str, pd.DataFrame]) -> None:
        normalized = {name: frame.astype(object).where(frame.notna(), None) for name, frame in sheets.items()}
        outcome = replace_workbook_sheets(self.path, normalized)
        if not outcome.written:
            raise QTimeDecorationAccessError(outcome.error or "Q-Time 工作簿保存失败。")

    def initialize_empty_template(self) -> bool:
        """Create an explicit header-only template, preserving every existing file."""
        from src.shared_kernel.utils.excel_tools import replace_workbook_sheets

        self.path.parent.mkdir(parents=True, exist_ok=True)
        with publication_lock(self.path):
            if self.path.exists():
                return False
            result = replace_workbook_sheets(self.path, _empty_tables())
            if not result.written:
                raise OSError("Q-Time empty template initialization failed")
        return True

    def ensure_tables(self) -> bool:
        """Create missing tables/empty headers; retain existing rows and metadata."""
        from src.shared_kernel.utils.excel_tools import replace_workbook_sheets

        templates = _empty_tables()
        if not _table_repairs(self.read() or {}, templates):
            return False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with publication_lock(self.path):
            # A producer may have published while this caller waited for the lock.
            repairs = _table_repairs(self.read() or {}, templates)
            if not repairs:
                return False
            result = replace_workbook_sheets(self.path, repairs)
            if not result.written:
                raise OSError("Q-Time result table initialization failed")
        return True

    def read(self) -> dict[str, pd.DataFrame] | None:
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            return None
        return self.workbook_reader(str(self.path.resolve()), stat.st_mtime_ns, stat.st_size)

    def source_signature(self) -> str:
        try:
            stat = self.path.stat()
            return f"{self.path.resolve()}:{stat.st_mtime_ns}:{stat.st_size}"
        except FileNotFoundError:
            return f"{self.path.resolve()}:missing"

    def save(self, shop: str, alerts: pd.DataFrame, products: pd.DataFrame, metadata: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with publication_lock(self.path):
            sheets = self.read() or {}
            updates = self._legacy_updates(sheets)
            sheets = {**sheets, **updates}
            meta = sheets.get("__meta__", pd.DataFrame(columns=["shop", "fingerprint"]))
            prior = meta.loc[meta["shop"].eq(shop)]
            alert_name, product_name = f"alerts_{shop}", f"products_{shop}"
            modern = len(prior) == 1 and prior.iloc[0].get("decision_schema") == 3
            if not updates and modern and prior.iloc[0].get("fingerprint") == metadata["fingerprint"]:
                return
            previous = _normalize_keys(sheets.get(alert_name, pd.DataFrame(columns=QTIME_PUBLISHED_COLUMNS)))
            if "flag" not in previous:
                if modern:
                    raise ValueError("Missing Q-Time flag in history")
                previous = previous.assign(flag=ConfigLoader.get_default_decoration_flag("qtime_oos"))
            incoming = _normalize_keys(alerts).drop_duplicates(QTIME_KEY_COLUMNS, keep="last")
            unassigned = sheets.get(UNASSIGNED_HISTORY)
            if unassigned is not None and not unassigned.empty:
                keys = pd.MultiIndex.from_frame(_normalize_keys(unassigned)[QTIME_KEY_COLUMNS])
                recovered = keys.isin(pd.MultiIndex.from_frame(incoming[QTIME_KEY_COLUMNS]))
                if recovered.any():
                    previous = pd.concat([previous, unassigned.loc[recovered]], ignore_index=True)
                    updates[UNASSIGNED_HISTORY] = unassigned.loc[~recovered]
            # The established identity is independent of shop. Reuse decisions already
            # retained for the same key in a different shop, never its measurements.
            known = _history_decisions(sheets)
            index = pd.MultiIndex.from_frame(known[QTIME_KEY_COLUMNS])
            shared = index.isin(pd.MultiIndex.from_frame(incoming[QTIME_KEY_COLUMNS])) & ~index.isin(
                pd.MultiIndex.from_frame(previous[QTIME_KEY_COLUMNS])
            )
            if shared.any():
                previous = pd.concat([previous, known.loc[shared]], ignore_index=True)
            history = refresh_alert_history(
                previous, incoming, QTIME_KEY_COLUMNS,
                default_flag=ConfigLoader.get_default_decoration_flag("qtime_oos"),
            )
            membership = pd.concat([sheets.get(product_name, products.iloc[:0]), products], ignore_index=True)
            membership = _normalize_keys(membership).drop_duplicates(QTIME_KEY_COLUMNS)
            windows = []
            if not prior.empty:
                old = prior.iloc[0]
                windows = (json.loads(old["coverage_windows"]) if modern else
                           [[pd.Timestamp(old[field]).date().isoformat() for field in ("coverage_start", "coverage_end")]])
            windows = merge_alert_coverage([*windows, [metadata["coverage_start"], metadata["coverage_end"]]])
            new = {**metadata, "decision_schema": 3, "candidate_count": len(history),
                   "product_count": len(membership), "coverage_windows": json.dumps(windows)}
            updates.update({alert_name: history, product_name: membership,
                            "__meta__": pd.concat([meta.loc[meta["shop"].ne(shop)], pd.DataFrame([new])],
                                                  ignore_index=True)})
            self._write(updates)
