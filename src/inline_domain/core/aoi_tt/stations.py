"""Station ownership shared by Inline measurement and alert projections."""

from __future__ import annotations


import pandas as pd


PARAM_CLASSIFICATION_SIGNATURE = "inline-station-classification-v5-spc-ppa"


def aoi_tt_station_mask(step_ids: pd.Series, suffixes: tuple[str, ...]) -> pd.Series:
    """Identify AOI_TT stations independently of their parameter metadata."""
    return step_ids.astype("string").str.strip().str.upper().str.endswith(suffixes, na=False)


def spc_ppa_mask(param_names: pd.Series) -> pd.Series:
    """PPA measurements belong to SPC independently of the station or catalog."""
    return param_names.astype("string").str.contains("PPA", case=False, regex=False, na=False)
