"""Daily AOI anomaly history. Only an actual hit can introduce a business key."""
from datetime import timedelta

import pandas as pd

from src.inline_domain.core.shared.density_trend_alerts import EVALUATION_VALUE_COLUMNS

LEDGER_SCHEMA = 3
STATUS_COLUMNS = ["daily_evaluable", "daily_alert", "is_alert"]


def trend_decision_keys(frame: pd.DataFrame) -> list[str]:
    if ("rs_code" in frame) == ("tt_name" in frame):
        raise ValueError("Invalid trend indicator")
    return ["prod_code", "factory", "step_id", "rs_code" if "rs_code" in frame else "tt_name", "target_date"]


def target_day(reference_date: object) -> str:
    return (pd.Timestamp(reference_date).date() - timedelta(days=1)).isoformat()


def normalize_keys(frame: pd.DataFrame, product: str, keys: list[str]) -> pd.DataFrame:
    if not frame.columns.is_unique or set(keys) - set(frame):
        raise ValueError("趋势预警台账缺少业务键或存在重复列")
    result = frame.copy().reset_index(drop=True)
    for name in keys:
        values = result[name].astype("string").str.strip()
        if values.isna().any() or values.eq("").any():
            raise ValueError("趋势预警业务键不能为空")
        if name == "target_date":
            values = values.map(lambda value: pd.Timestamp(value).date().isoformat())
        result[name] = values.astype(object)
    if not result["prod_code"].eq(product).all() or result.duplicated(keys).any():
        raise ValueError("趋势预警产品不匹配或业务键重复")
    return result


def normalize_trend_rows(frame: pd.DataFrame, product: str, *, reference_date: object = None) -> pd.DataFrame:
    keys = trend_decision_keys(frame)
    result = normalize_keys(frame, product, keys)
    if set(EVALUATION_VALUE_COLUMNS) - set(result):
        raise ValueError("Invalid trend evaluation columns")
    if reference_date is not None and not result.target_date.eq(target_day(reference_date)).all():
        raise ValueError("Invalid trend evaluation date")
    for name in STATUS_COLUMNS:
        values = result[name].astype(str).str.strip().str.lower()
        if not values.isin(["true", "false", "1", "0", "1.0", "0.0"]).all():
            raise ValueError("Invalid trend evaluation status")
        result[name] = values.isin(["true", "1", "1.0"])
    if (result.is_alert.ne(result.daily_alert) | (result.is_alert & ~result.daily_evaluable)).any():
        raise ValueError("Inconsistent trend alert status")
    return result


def trend_flag(value: object) -> bool | str:
    """Like SPC, only explicit False releases a hit. Blank is undecided."""
    token = "" if pd.isna(value) else str(value).strip().lower()
    if token in ("false", "0", "0.0"):
        return False
    if token in ("true", "ture", "1", "1.0"):
        return True
    if token in ("delete", ""):
        return "Delete" if token else ""
    raise ValueError("趋势预警 flag 应填写 True、False 或 Delete")


def reconcile_trend_history(
    history: pd.DataFrame, evaluation: pd.DataFrame, *, reference_date: object, default_flag: bool,
) -> pd.DataFrame:
    """Refresh previously triggered keys, preserving decisions, notes and other dates."""
    keys = trend_decision_keys(evaluation)
    saved = history.copy().astype(object)
    current = evaluation.set_index(keys)
    prior = pd.MultiIndex.from_frame(saved[keys])
    generated = [name for name in EVALUATION_VALUE_COLUMNS if name not in keys]
    review = saved.target_date.eq(target_day(reference_date))
    if review.any():
        updates = current.reindex(prior[review])[generated].copy()
        missing = updates.is_alert.isna()
        updates.loc[missing, STATUS_COLUMNS] = False
        saved.loc[review, generated] = updates.to_numpy(dtype=object)
    new_hits = current.loc[current.is_alert & ~current.index.isin(prior)].reset_index()
    if not new_hits.empty:
        additions = new_hits.assign(flag=default_flag).reindex(columns=saved.columns)
        saved = pd.concat([saved, additions.astype(object)], ignore_index=True)
    return saved.where(saved.notna(), None)
