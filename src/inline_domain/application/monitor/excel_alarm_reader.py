"""Consume authoritative product-sheet decisions, never original measurements."""

from __future__ import annotations

from typing import Protocol

import pandas as pd

from src.inline_domain.core.aoi_tt.alert_points import TT_ALERT_POLICY_VERSION, normalize_tt_identity

from src.inline_domain.application.shared.ooc_history_service import OocHistoryService
from src.inline_domain.application.shared.oos_history_service import OosHistoryService, OosProductRead
from src.inline_domain.core.monitor.excel_contract import ExcelAlarmReadError
from src.inline_domain.core.aoi_tt.stations import PARAM_CLASSIFICATION_SIGNATURE, aoi_tt_station_mask, spc_ppa_mask
from src.shared_kernel.config import ConfigLoader


class ExcelAlarmStorePort(Protocol):
    """Read-only generated-workbook operations required by the application."""

    def read(self, scope: str, product: str) -> dict | None: ...

    def source_signature(self, products: list[str], scopes: list[str]) -> str: ...


class ExcelAlarmReader:
    def __init__(self, store: ExcelAlarmStorePort, alarm_type: str = "oos", *, strict_empty: bool = False) -> None:
        self._store = store
        self.alarm_type = alarm_type.upper()
        self._strict_empty = strict_empty
        if self.alarm_type not in {"OOS", "OOC"}:
            raise ValueError(f"Unsupported alarm type: {alarm_type}")
        self._projector = OosHistoryService if self.alarm_type == "OOS" else OocHistoryService

    def has_history(self, scope: str, prod_code: str) -> bool:
        # Route legacy matrix consumers through this reader even for missing input;
        # they must not fall back to raw-data analysis.
        return True

    def source_signature(self, products: list[str], scopes: list[str]) -> str:
        parts = [
            PARAM_CLASSIFICATION_SIGNATURE,
            repr(ConfigLoader.get_aoi_tt_station_suffixes()),
            self.alarm_type,
            self._store.source_signature(products, scopes),
            repr(ConfigLoader.get_inline_data_exclusion()),
        ]
        if "aoi_tt" in scopes:
            parts.append(TT_ALERT_POLICY_VERSION)
        return ":".join(parts)

    def read_product(self, scope: str, prod_code: str) -> OosProductRead:
        frame = self.read_detail(scope, prod_code)
        if frame is None:
            empty = self._projector.project_detail(scope, pd.DataFrame())
            return OosProductRead(empty, empty.copy(), "missing", None)
        projected = self._projector.project_detail(scope, frame)
        mask = projected["flag"].map(self._projector._is_false_flag)
        alerts = projected.loc[mask.astype(bool)].reset_index(drop=True)
        return OosProductRead(projected, alerts, "excel", frame.attrs.get("refreshed_at"))

    def read_detail(self, scope: str, prod_code: str) -> pd.DataFrame | None:
        """Read validated effective product rows while preserving source keys."""
        payload = self._store.read(scope, prod_code)
        if payload is None:
            return None
        frame = payload["frame"].copy()
        frame.columns = [str(column).strip() for column in frame.columns]
        if "Flag" in frame.columns and "flag" not in frame.columns:
            frame = frame.rename(columns={"Flag": "flag"})
        if scope == "aoi_tt":
            frame = normalize_tt_identity(frame)
        self._validate(scope, prod_code, frame)
        if "flag" in frame:
            frame = frame.loc[frame["flag"].ne("Delete")].copy()
        if not frame.empty and scope in {"aoi_tt", "spc", "ctq"}:
            # Reapply current station ownership without rewriting saved decisions.
            tt_station = aoi_tt_station_mask(frame["step_id"], ConfigLoader.get_aoi_tt_station_suffixes())
            ppa = spc_ppa_mask(frame["tt_name" if scope == "aoi_tt" else "param_name"])
            if scope == "spc":
                frame = frame.loc[~tt_station | ppa].copy()
            else:
                frame = frame.loc[(tt_station if scope == "aoi_tt" else ~tt_station) & ~ppa].copy()
        frame.attrs["refreshed_at"] = self._refresh_time(payload["refresh_meta"], scope, prod_code)
        return frame

    def _validate(self, scope: str, product: str, frame: pd.DataFrame) -> None:
        if scope not in {"spc", "ctq", "aoi_tt", "aoi_rs"}:
            raise ValueError(f"Unsupported monitor scope: {scope}")
        if frame.empty and not self._strict_empty:
            return
        required = {"factory", "prod_code", "step_id", "flag"}
        if scope in {"spc", "ctq"}:
            required |= {"param_name", "sheet_id", "sheet_start_time"}
            required |= {"sheet_max", "sheet_min", "usl", "lsl", "oos_type"} if self.alarm_type == "OOS" else {"sheet_mean", "ucl", "lcl", "ooc_type"}
        elif scope == "aoi_tt":
            required |= {"tt_name", "chart_kind", "point_id", "start_time", "tt_qty"}
            required |= {"usl"} if self.alarm_type == "OOS" else {"ucl", "ooc_type"}
        else:
            required |= {"rs_code", "point_id", "sheet_start_time", "value"}
            # Empty legacy AOI_RS sheets need no object-kind discrimination.
            # Nonempty sources must still identify Sheet versus Lot explicitly.
            if self._strict_empty and not frame.empty:
                required.add("chart_kind")
            required |= {"spec"} if self.alarm_type == "OOS" else {"ucl", "lcl", "ooc_type"}
        missing = required - set(frame.columns)
        if missing:
            raise ExcelAlarmReadError(f"{scope}/{product} {self.alarm_type}: missing columns {sorted(missing)}")
        if frame.empty:
            return
        if not frame["prod_code"].astype(str).str.strip().eq(product).all():
            raise ExcelAlarmReadError(f"{scope}/{product}: product sheet contains another product")
        flags = frame["flag"].map(lambda value: str(value).strip().lower())
        allowed = {"true", "false", "0", "1", "0.0", "1.0", "yes", "no", "y", "n", "是", "否", "修饰", "不修饰", "截断", "不截断", "delete", "", "nan", "none", "<na>"}
        if not flags.isin(allowed).all():
            raise ExcelAlarmReadError(f"{scope}/{product}: invalid flag values")
        frame["flag"] = (~flags.isin({"false", "0", "0.0", "no", "n", "否", "不修饰", "不截断"})).astype(object)
        frame.loc[flags.eq("delete"), "flag"] = "Delete"
        event_column = "start_time" if scope == "aoi_tt" else "sheet_start_time"
        if pd.to_datetime(frame[event_column], errors="coerce").isna().any():
            raise ExcelAlarmReadError(f"{scope}/{product}: invalid event time")

    @staticmethod
    def _refresh_time(meta: pd.DataFrame, scope: str, product: str) -> pd.Timestamp | None:
        if meta.empty:
            return None
        required = {"scope", "prod_code", "last_generated_at"}
        if not required.issubset(meta.columns):
            raise ExcelAlarmReadError("Invalid __refresh_meta__ schema")
        rows = meta.loc[meta["scope"].astype(str).str.lower().eq(scope) & meta["prod_code"].astype(str).eq(product)]
        if rows.empty:
            return None
        parsed = pd.to_datetime(rows["last_generated_at"], errors="coerce")
        if parsed.isna().any():
            raise ExcelAlarmReadError("Invalid __refresh_meta__ generation time")
        return parsed.max()
