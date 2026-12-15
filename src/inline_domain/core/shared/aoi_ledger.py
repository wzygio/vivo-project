"""AOI Sheet/Lot decisions live on their measurement rows."""
from __future__ import annotations

from collections.abc import Collection

import pandas as pd

from src.inline_domain.core.aoi_tt.alert_points import normalize_tt_ledger
from src.inline_domain.core.shared.oos_decoration import (
    _normalize_key_columns,
    merge_detail_with_decoration_flags,
)


def is_aoi_ledger(keys: Collection[str]) -> bool:
    return "point_id" in keys and ("rs_code" in keys or "tt_name" in keys)


def aoi_detail(frame: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    """Normalize legacy TT Sheet identity and the two supported Flag spellings."""
    detail = normalize_tt_ledger(frame, keys)
    if "Flag" in detail and "flag" not in detail:
        detail = detail.rename(columns={"Flag": "flag"})
    if not detail.empty and set(keys) - set(detail):
        raise ValueError("AOI 明细缺少业务键")
    detail = _normalize_key_columns(detail, keys)
    if not detail.empty and detail.duplicated(keys).any():
        raise ValueError("AOI 明细存在重复业务键")
    return detail


def current_aoi_detail(frame: pd.DataFrame) -> pd.DataFrame:
    """Legacy product sheets contained current records only."""
    if "is_current" not in frame:
        return frame.copy()
    active = frame["is_current"].astype(str).str.strip().str.lower()
    if not active.isin(["true", "false", "1", "0", "1.0", "0.0"]).all():
        raise ValueError("AOI 明细当前状态无效")
    return frame.loc[active.isin(["true", "1", "1.0"])].drop(columns="is_current").copy()


def aoi_flags(detail: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    if detail.empty:
        return pd.DataFrame(columns=[*keys, "flag"])
    rows = aoi_detail(detail, keys)
    if "flag" not in rows:
        rows["flag"] = True
    return rows[[*keys, "flag"]].copy()


def merge_aoi_flags(
    new_rows: pd.DataFrame, saved: pd.DataFrame, keys: list[str],
) -> pd.DataFrame:
    """Defaults belong only to new keys. An old key keeps its own decision."""
    facts = new_rows.drop(columns="flag")
    flags = pd.concat([new_rows[[*keys, "flag"]], aoi_flags(saved, keys)], ignore_index=True)
    return merge_detail_with_decoration_flags(facts, flags, keys)


def reconcile_aoi_detail(
    current: pd.DataFrame, previous: pd.DataFrame, keys: list[str],
) -> pd.DataFrame:
    """Retain absent rows and operator columns without reporting stale anomalies."""
    current = aoi_detail(current, keys)
    if previous.empty:
        return current.assign(is_current=True)
    previous = aoi_detail(previous, keys)
    if "flag" not in previous:
        previous["flag"] = True
    old = previous.set_index(keys)
    fresh = current.set_index(keys)
    result = old.reindex(old.index.union(fresh.index, sort=False)).copy()
    result["is_current"] = result.index.isin(fresh.index)
    for column in fresh:
        if column == "flag":
            result[column] = result[column].where(result.index.isin(old.index), fresh[column])
        else:
            result[column] = fresh[column].reindex(result.index).where(
                result["is_current"], result.get(column),
            )
    columns = [*current.columns, "is_current"]
    columns.extend(name for name in previous if name not in columns)
    return result.reset_index().reindex(columns=columns)
