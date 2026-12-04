"""Combine observed alert facts while retaining the flag on an existing key."""
from datetime import date, timedelta

import pandas as pd


def refresh_alert_history(previous: pd.DataFrame, observed: pd.DataFrame, keys: list[str], *,
                          default_flag: bool = True) -> pd.DataFrame:
    """Refresh observed facts and retain historical keys and flags."""
    if previous.duplicated(keys).any() or observed.duplicated(keys).any():
        raise ValueError("Duplicate alert history identity")
    if observed.empty:
        return previous.copy()
    facts = observed.drop(columns="flag", errors="ignore").merge(
        previous[[*keys, "flag"]], on=keys, how="left", indicator=True, validate="one_to_one",
    )
    facts["flag"] = facts["flag"].astype(object).where(facts["_merge"].eq("both"), default_flag)
    refreshed = pd.MultiIndex.from_frame(facts[keys])
    preserved = previous.loc[~pd.MultiIndex.from_frame(previous[keys]).isin(refreshed)]
    facts = facts.drop(columns="_merge")
    return facts.reset_index(drop=True) if preserved.empty else pd.concat([preserved, facts], ignore_index=True)


def merge_alert_coverage(windows: list[list[str]]) -> list[list[str]]:
    """Combine proven overlapping or adjacent windows, leaving any gaps intact."""
    merged: list[tuple[date, date]] = []
    for start, end in sorted((date.fromisoformat(a), date.fromisoformat(b)) for a, b in windows):
        if start > end:
            raise ValueError("Invalid alert history coverage")
        if merged and (start - merged[-1][1]) <= timedelta(days=1):
            first, last = merged[-1]
            merged[-1] = first, max(last, end)
        else:
            merged.append((start, end))
    return [[start.isoformat(), end.isoformat()] for start, end in merged]


def alert_window_is_covered(windows: list[list[str]], start: str, end: str) -> bool:
    return any(first <= start <= end <= last for first, last in windows)
