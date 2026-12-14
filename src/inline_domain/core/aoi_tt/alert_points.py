"""Shared identities and raw Total measurements for TT Sheet and Lot alerts."""

from __future__ import annotations

from collections.abc import Iterable

import pandas as pd

from src.inline_domain.core.aoi_tt.aoi_tt_calculator import build_lot_point_df

TT_ALERT_POLICY_VERSION = "tt-sheet-lot-mean-v1"

# A step identifies its factory. Older decision sheets used sheet_id as the final key.
TT_SHEET_KEYS = ["prod_code", "step_id", "tt_name", "sheet_id"]
TT_POINT_KEYS = ["prod_code", "step_id", "tt_name", "chart_kind", "point_id"]
TT_POINT_COLUMNS = ["factory", *TT_POINT_KEYS, "sheet_id", "lot_id", "start_time", "tt_qty"]


def normalize_tt_identity(frame: pd.DataFrame) -> pd.DataFrame:
    """Read legacy Sheet rows without inferring Lot from the Sheet's parent lot_id."""
    if "chart_kind" not in frame and "point_id" not in frame and "sheet_id" in frame:
        return frame.assign(chart_kind="sheet", point_id=frame["sheet_id"].fillna("").astype(str))
    if "chart_kind" in frame or "point_id" in frame:
        if not {"chart_kind", "point_id"}.issubset(frame):
            raise ValueError("Incomplete AOI_TT point identity")
        if not frame["chart_kind"].isin(["sheet", "lot"]).all() or (
            frame["point_id"].fillna("").astype(str).str.strip().eq("").any()
        ):
            raise ValueError("Invalid AOI_TT point identity")
    return frame


def build_tt_alert_points(details: pd.DataFrame) -> pd.DataFrame:
    """Use the raw Sheet count or Lot mean per tested Sheet, before decoration."""
    if details.empty:
        return pd.DataFrame(columns=TT_POINT_COLUMNS)
    if "particle_size" in details:
        details = details.loc[details["particle_size"].fillna("Total").eq("Total")]
    sheets = details.copy()
    sheets["start_time"] = pd.to_datetime(sheets["start_time"], errors="coerce")
    sheets["tt_qty"] = pd.to_numeric(sheets["tt_qty"], errors="coerce")
    sheets = sheets.loc[sheets["sheet_id"].fillna("").astype(str).str.strip().ne("")].copy()
    sheets["chart_kind"] = "sheet"
    sheets["point_id"] = sheets["sheet_id"].astype(str)
    frames = [sheets.reindex(columns=TT_POINT_COLUMNS)]
    if "lot_id" in sheets:
        valid = sheets["lot_id"].fillna("").astype(str).str.strip().ne("")
        valid &= sheets["tt_qty"].notna() & sheets["start_time"].notna()
        for product, group in sheets.loc[valid].groupby("prod_code", sort=False):
            lots = build_lot_point_df(group)
            frames.append(lots.assign(
                prod_code=product, chart_kind="lot", point_id=lots["lot_id"].astype(str),
                sheet_id="", start_time=lots["first_start_time"], tt_qty=lots["value"],
            )[TT_POINT_COLUMNS])
    return pd.concat(frames, ignore_index=True)


def normalize_tt_ledger(frame: pd.DataFrame, keys: Iterable[str] | None) -> pd.DataFrame:
    """Upgrade only TT ledgers at shared workbook and history boundaries."""
    if keys is not None and {"tt_name", "point_id"}.issubset(keys):
        return normalize_tt_identity(frame)
    return frame
