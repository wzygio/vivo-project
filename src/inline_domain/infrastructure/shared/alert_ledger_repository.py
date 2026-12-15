"""Excel adapter for Inline OOS and OOC detail and decision ledgers."""

from __future__ import annotations

import hashlib
import logging
from datetime import datetime
from pathlib import Path
from typing import Iterable

import pandas as pd

from src.inline_domain.core.aoi_tt.alert_points import normalize_tt_ledger
from src.inline_domain.core.shared.aoi_ledger import (
    aoi_flags, current_aoi_detail, is_aoi_ledger, merge_aoi_flags, reconcile_aoi_detail,
)
from src.inline_domain.core.shared.auto_decoration import release_exempt_parameter_flags
from src.inline_domain.core.shared.alert_ledger_names import ledger_key
from src.inline_domain.core.shared.oos_decoration import (
    DECISION_FLAG_COLUMN,
    OOS_DECORATION_COLUMNS,
    OOS_DECORATION_FILE_NAME,
    REFRESH_META_SHEET_NAME,
    RefreshDecision,
    _empty_decisions_frame,
    _empty_decoration_frame,
    _normalize_key_columns,
    _ordered_existing_columns,
    _resolve_key_columns,
    _upsert_refresh_meta_row,
    build_refresh_meta_row,
    compute_decision_signature,
    get_decision_sheet_name,
    merge_detail_with_decoration_flags,
    should_regenerate_detail,
)
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.utils.excel_tools import (
    _read_encrypted_xlsx_via_com,
    list_workbook_sheet_names,
    read_workbook_sheet,
    read_workbook_sheets,
    replace_workbook_sheets,
)

from src.inline_domain.application.shared.decoration_ports import (
    AlertLedgerReadError,
    AlertLedgerWriteError,
    AlertLedgerPersistOutcome,
)
from src.inline_domain.infrastructure.shared.aoi_refresh import read_aoi_refresh, write_aoi_refresh
from src.inline_domain.infrastructure.shared.date_exclusion import apply_inline_date_exclusion

logger = logging.getLogger(__name__)


def get_alert_ledger_path(
    product_dir: Path,
    file_name: str = OOS_DECORATION_FILE_NAME,
) -> Path:
    return product_dir / file_name


def load_alert_ledger(
    product_dir: Path,
    file_name: str = OOS_DECORATION_FILE_NAME,
    sheet_name: str | None = None,
    key_columns: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Load the generated detail sheet, with enterprise-encryption fallback."""
    path = get_alert_ledger_path(product_dir, file_name)
    if not path.exists():
        return _empty_decoration_frame() if key_columns is None else pd.DataFrame()
    try:
        frame = pd.read_excel(path, sheet_name=sheet_name or 0, engine="openpyxl", dtype=object)
    except ValueError:
        return _empty_decoration_frame() if key_columns is None else pd.DataFrame()
    except Exception as excel_exc:
        try:
            frame = _read_encrypted_xlsx_via_com(path, sheet_name)
        except Exception as com_exc:
            logger.error(
                "Inline decoration workbook read failed: %s (openpyxl=%s, COM=%s)",
                path,
                excel_exc,
                com_exc,
            )
            raise AlertLedgerReadError(
                f"Unable to read existing Inline alert file: {path}"
            ) from com_exc
    if frame.empty:
        return _empty_decoration_frame() if key_columns is None else pd.DataFrame()
    keys = _resolve_key_columns(key_columns)
    frame = _normalize_key_columns(normalize_tt_ledger(frame, keys), keys)
    if is_aoi_ledger(keys):
        frame = current_aoi_detail(frame)
    frame = apply_inline_date_exclusion(
        frame, time_column="start_time" if "start_time" in frame.columns else "sheet_start_time",
    )
    return (
        _ordered_existing_columns(frame, OOS_DECORATION_COLUMNS)
        if key_columns is None
        else frame
    )


def load_alert_decisions(
    product_dir: Path,
    file_name: str = OOS_DECORATION_FILE_NAME,
    sheet_name: str | None = None,
    key_columns: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Load decisions from the product detail for AOI, or the dedicated SPC/CTQ ledger."""
    keys = _resolve_key_columns(key_columns)
    path = get_alert_ledger_path(product_dir, file_name)
    if not path.exists():
        return _empty_decisions_frame(keys)
    if is_aoi_ledger(keys):
        try:
            return aoi_flags(read_workbook_sheet(path, sheet_name or "Sheet1", preserve_text=True), keys)
        except Exception as exc:
            raise AlertLedgerReadError(f"Unable to read AOI detail [{sheet_name}]: {path}") from exc
    decision_sheet = get_decision_sheet_name(sheet_name)
    names = list_workbook_sheet_names(path)
    if names is None:
        raise AlertLedgerReadError(
            f"Unable to enumerate sheets of existing Inline alert workbook: {path}"
        )
    if decision_sheet not in names:
        return _empty_decisions_frame(keys)
    try:
        frame = read_workbook_sheet(path, decision_sheet, preserve_text=True)
    except Exception as exc:
        raise AlertLedgerReadError(
            f"Unable to read existing Inline alert decision sheet [{decision_sheet}]: {path}"
        ) from exc
    if frame.empty:
        return _empty_decisions_frame(keys)
    return _ordered_existing_columns(
        _normalize_key_columns(normalize_tt_ledger(frame, keys), keys),
        [*keys, DECISION_FLAG_COLUMN],
    )


def load_refresh_meta(
    product_dir: Path,
    file_name: str,
    scope: str | None,
    prod_code: str | None,
) -> dict | None:
    path = get_alert_ledger_path(product_dir, file_name)
    if not path.exists():
        return None
    try:
        if scope in {"aoi_rs", "aoi_tt"}:
            frame = read_aoi_refresh(path)
        else:
            frame = read_workbook_sheet(path, REFRESH_META_SHEET_NAME)
    except Exception as exc:
        logger.warning("Inline decoration refresh metadata unavailable: %s (%s)", path, exc)
        return None
    return _refresh_meta(frame, scope, prod_code)


def _refresh_meta(frame: pd.DataFrame, scope: str | None, prod_code: str | None) -> dict | None:
    if frame.empty or not {"scope", "prod_code"}.issubset(frame.columns):
        return None
    matched = frame.loc[
        frame["scope"].fillna("").astype(str).eq(str(scope))
        & frame["prod_code"].fillna("").astype(str).eq(str(prod_code))
    ]
    if matched.empty:
        return None
    row = matched.iloc[-1]
    generated_at = pd.to_datetime(row.get("last_generated_at"), errors="coerce")

    def text_value(column: str) -> str | None:
        value = row.get(column)
        return None if value is None or pd.isna(value) else str(value)

    return {
        "scope": str(row.get("scope")),
        "prod_code": str(row.get("prod_code")),
        "last_generated_at": None
        if pd.isna(generated_at)
        else generated_at.to_pydatetime(),
        "product_revision": text_value("product_revision"),
        "decision_signature": text_value("decision_signature"),
        "detail_row_count": row.get("detail_row_count"),
        "detail_signature": text_value("detail_signature"),
    }


def persist_alert_ledger_outcome(
    product_dir: Path,
    detail_df: pd.DataFrame,
    file_name: str = OOS_DECORATION_FILE_NAME,
    sheet_name: str | None = None,
    key_columns: Iterable[str] | None = None,
    *,
    scope: str | None = None,
    prod_code: str | None = None,
    product_revision: str | None = None,
    decision_signature: str | None = None,
    now: datetime | None = None,
    force: bool = False,
    alarm_type: str | None = None,
    default_flag: bool | None = None,
    parameter_column: str | None = None,
    exempt_param_name_contains: Iterable[str] | None = None,
) -> AlertLedgerPersistOutcome:
    """Merge decisions and atomically persist generated detail/metadata sheets."""
    product_dir.mkdir(parents=True, exist_ok=True)
    path = get_alert_ledger_path(product_dir, file_name)
    with publication_lock(path):
        sheet = sheet_name or "Sheet1"
        keys = _resolve_key_columns(key_columns)
        decision_sheet = get_decision_sheet_name(sheet)
        aoi = is_aoi_ledger(keys)
        if aoi:
            try:
                workbook = read_workbook_sheets(path, preserve_text=True)
            except Exception as exc:
                raise AlertLedgerReadError(f"Unable to read AOI workbook: {path}") from exc
            sheet_names = list(workbook)
            previous = workbook.get(sheet, pd.DataFrame())
            existing_meta = read_aoi_refresh(path, workbook)
            obsolete = tuple(name for name in (decision_sheet, REFRESH_META_SHEET_NAME) if name in workbook)
        else:
            sheet_names = list_workbook_sheet_names(path)
            decisions = load_alert_decisions(product_dir, file_name, sheet_name, keys)
        if default_flag is None:
            default_flag = ConfigLoader.get_default_decoration_flag(ledger_key(scope or "spc", alarm_type or "oos"))
        default_rows = merge_detail_with_decoration_flags(
            detail_df, pd.DataFrame(), keys, default_flag=default_flag,
        )
        exemptions = tuple(sorted({
            str(value).strip().casefold()
            for value in exempt_param_name_contains or ()
            if value is not None and str(value).strip()
        }))
        if scope != "spc":
            default_rows = release_exempt_parameter_flags(default_rows, parameter_column, exemptions)
        if aoi:
            merged = merge_aoi_flags(default_rows, previous, keys)
            stored = reconcile_aoi_detail(merged, previous, keys)
            decisions = aoi_flags(stored, keys)
            additions = bool(obsolete) or len(stored) != len(previous)
        else:
            decision_columns = [*keys, DECISION_FLAG_COLUMN]
            # Import decisions from a pre-ledger detail sheet before initializing new keys.
            previous = read_workbook_sheet(path, sheet, preserve_text=True) if sheet_names and sheet in sheet_names else pd.DataFrame()
            previous = normalize_tt_ledger(previous, keys)
            sources = [decisions]
            if set(keys).issubset(previous):
                if DECISION_FLAG_COLUMN not in previous:
                    previous[DECISION_FLAG_COLUMN] = previous.get("Flag", True)
                sources.append(_normalize_key_columns(previous, keys)[decision_columns].drop_duplicates(keys, keep="last"))
            sources.append(default_rows[decision_columns])
            ledger = pd.concat(sources, ignore_index=True).drop_duplicates(keys, keep="first")
            additions = len(ledger) != len(decisions)
            decisions = ledger
            merged = merge_detail_with_decoration_flags(detail_df, decisions, keys)
            if scope == "spc":
                merged = release_exempt_parameter_flags(merged, parameter_column, exemptions)
            stored = merged
        detail_signature = hashlib.sha256(
            merged.to_json(orient="split", date_format="iso", index=False).encode("utf-8")
        ).hexdigest()
        effective_now = now or datetime.now()
        effective_revision = "" if product_revision is None else str(product_revision)
        effective_signature = decision_signature or compute_decision_signature(decisions, keys)
        if parameter_column is not None:
            # SPC computes an effective exemption. AOI only applies it to new keys.
            # Config changes must rewrite it even before the detail refresh TTL expires.
            effective_signature = hashlib.sha256(
                repr((effective_signature, parameter_column, exemptions)).encode("utf-8")
            ).hexdigest()
        meta = None
        if scope:
            meta = (
                _refresh_meta(existing_meta, scope, prod_code or sheet) if aoi
                else load_refresh_meta(product_dir, file_name, scope, prod_code or sheet)
            )
        refresh = should_regenerate_detail(
            current_sheet_exists=sheet_names is not None and sheet in sheet_names,
            last_generated_at=meta["last_generated_at"] if meta else None,
            stored_product_revision=meta["product_revision"] if meta else None,
            current_product_revision=effective_revision,
            stored_decision_signature=meta["decision_signature"] if meta else None,
            current_decision_signature=effective_signature,
            now=effective_now,
        )
        if force or scope is None or additions:
            refresh = RefreshDecision(True, refresh.reason)
        elif (not refresh.should_write and meta.get("detail_signature")
              and meta["detail_signature"] != detail_signature):
            # Displays now read the committed file. Never return fresh memory while
            # leaving changed result rows hidden behind an unchanged input revision.
            refresh = RefreshDecision(True, "detail_changed")
        if refresh.should_write:
            sheets: dict[str, pd.DataFrame] = {sheet: stored}
            if not aoi and (additions or sheet_names is None or decision_sheet not in sheet_names):
                sheets[decision_sheet] = decisions
            if scope is not None:
                meta_row = build_refresh_meta_row(
                    scope,
                    prod_code or sheet,
                    effective_now,
                    effective_revision,
                    effective_signature,
                    len(merged),
                    detail_signature=detail_signature,
                )
                if not aoi:
                    existing_meta = read_workbook_sheet(path, REFRESH_META_SHEET_NAME)
                    sheets[REFRESH_META_SHEET_NAME] = _upsert_refresh_meta_row(existing_meta, meta_row)
            result = (
                replace_workbook_sheets(path, sheets, remove_sheets=obsolete)
                if aoi and obsolete else replace_workbook_sheets(path, sheets)
            )
            if not result.written:
                raise AlertLedgerWriteError(
                    f"Failed to persist Inline alert workbook {path}: {result.error}"
                )
            if aoi and scope is not None:
                write_aoi_refresh(path, _upsert_refresh_meta_row(existing_meta, meta_row))
            elif aoi and REFRESH_META_SHEET_NAME in obsolete:
                write_aoi_refresh(path, existing_meta)
        logger.info(
            "Inline decoration refresh: product=%s scope=%s reason=%s write=%s rows=%s",
            prod_code or sheet,
            scope,
            refresh.reason,
            refresh.should_write,
            len(merged),
        )
        return AlertLedgerPersistOutcome(merged, decisions, refresh)


def persist_alert_ledger(
    product_dir: Path,
    detail_df: pd.DataFrame,
    file_name: str = OOS_DECORATION_FILE_NAME,
    sheet_name: str | None = None,
    key_columns: Iterable[str] | None = None,
    **kwargs: object,
) -> pd.DataFrame:
    """Backward-compatible adapter entry returning only the merged detail frame."""
    return persist_alert_ledger_outcome(
        product_dir,
        detail_df,
        file_name,
        sheet_name,
        key_columns,
        **kwargs,
    ).decoration_df
