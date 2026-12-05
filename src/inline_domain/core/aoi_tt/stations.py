"""Station ownership shared by Inline measurement and alert projections."""

from __future__ import annotations


import pandas as pd


PARAM_CLASSIFICATION_SIGNATURE = "inline-station-classification-v4"


def aoi_tt_station_mask(step_ids: pd.Series, suffixes: tuple[str, ...]) -> pd.Series:
    """Identify AOI_TT stations independently of their parameter metadata."""
    return step_ids.astype("string").str.strip().str.upper().str.endswith(suffixes, na=False)
