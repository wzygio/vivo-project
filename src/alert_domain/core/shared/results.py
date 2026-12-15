"""Native display payloads shared by individual reports and the alert matrix."""
from __future__ import annotations

from collections.abc import Sequence

import pandas as pd

CELL_STATE_OK = "ok"
CELL_STATE_ALERT = "alert"
CELL_STATE_NO_DATA = "no_data"
CELL_STATE_ERROR = "error"
VALID_CELL_STATES = frozenset(
    {CELL_STATE_OK, CELL_STATE_ALERT, CELL_STATE_NO_DATA, CELL_STATE_ERROR}
)

UNAVAILABLE = "预警结果暂不可用，请更新对应报表后重试。"


def alert_result(state: str, records: pd.DataFrame | None = None, *,
            alerts: pd.DataFrame | None = None, factory_column: str = "factory",
            message: str = "", metadata: dict | None = None) -> dict:
    frame = records.copy() if records is not None else pd.DataFrame()
    factories = sorted({str(value).strip().upper() for value in frame.get(
        factory_column, pd.Series(dtype=str)).dropna() if str(value).strip()})
    return {"state": state, "records": frame, "alerts": frame.copy() if alerts is None else alerts,
            "alert_factories": factories, "message": message, "metadata": metadata or {}}


def combine_product_results(results: Sequence[dict]) -> dict:
    """A combined view cannot report success when any requested product failed."""
    if not results:
        return alert_result("no_data")
    if any(item["state"] == "error" for item in results):
        return alert_result("error", message=UNAVAILABLE)
    frames = [item["alerts"] for item in results if not item["alerts"].empty]
    alerts = (pd.concat(frames, ignore_index=True).drop_duplicates().reset_index(drop=True)
              if frames else results[0]["alerts"].iloc[:0].copy())
    state = "alert" if len(alerts) else "no_data" if all(item["state"] == "no_data" for item in results) else "ok"
    records = [item["records"] for item in results if not item["records"].empty]
    result = alert_result(state, alerts=alerts)
    if records:
        result["records"] = pd.concat(records, ignore_index=True).drop_duplicates().reset_index(drop=True)
    result["alert_factories"] = sorted({factory for item in results for factory in item["alert_factories"]})
    return result
