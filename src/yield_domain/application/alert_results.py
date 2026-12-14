"""Publish prepared Yield alerts and read them without analysis or database access."""
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
import hashlib
import json
from typing import Protocol

import pandas as pd
from src.shared_kernel.core.alert_history import alert_window_is_covered

LOT_COLUMNS = ["超规 Lot ID", "异常 Code", "管控规格线", "实际不良率", "不良panel数", "入库时间", "阵列投入时间"]
LOT_ATTRIBUTION_COLUMNS = ["defect_group", "factory"]
TREND_COLUMNS = ["level", "defect_group", "defect_desc", "time_period", "curr_rate", "prev_rate", "rules", "period_scope"]
RESULT_COLUMNS = {"lot": LOT_COLUMNS, "trend": TREND_COLUMNS}
RESULT_SCHEMA_VERSION = 1
TREND_ALERT_SCOPES = ("weekly",)
LOT_RELEASE_KEYS = ["超规 Lot ID", "异常 Code", "入库时间"]
LOT_RELEASE_COLUMNS = [*LOT_RELEASE_KEYS, "flag"]
LOT_HISTORY_INCOMPLETE = "history_incomplete"
TREND_HISTORY_ELIGIBLE = "history_eligible"
TREND_RELEASE_KEYS = ["level", "defect_group", "defect_desc", "time_period", "period_scope"]
RELEASE_KEYS = {"lot": LOT_RELEASE_KEYS, "trend": TREND_RELEASE_KEYS}


def is_lot_released(value: object) -> bool:
    """Missing, deleted or unrecognised decisions never release an alert."""
    if pd.isna(value):
        return False
    return str(value).strip().lower() in {"false", "0", "0.0", "no", "n"}


def _release_keys(frame: pd.DataFrame, kind: str) -> pd.DataFrame:
    keys = RELEASE_KEYS[kind]
    if set(keys) - set(frame.columns):
        raise ValueError("Incomplete Yield release identity")
    result = frame.copy()
    for column in keys:
        result[column] = result[column].astype("string").str.strip()
        missing = result[column].isna() | result[column].eq("")
        if column == "defect_desc":
            missing &= result["level"].ne("group")
        if missing.any():
            raise ValueError("Invalid Yield release identity")
    if kind == "trend":
        result["defect_desc"] = result["defect_desc"].fillna("")
        return result
    dates = pd.to_datetime(result["入库时间"], format="mixed", errors="coerce")
    if dates.isna().any():
        raise ValueError("Invalid Yield release event date")
    result["入库时间"] = dates.dt.strftime("%Y/%m/%d")
    return result


def merge_lot_release_controls(
    records: pd.DataFrame, decisions: pd.DataFrame | None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Merge authoritative decisions, retaining history and denying every new key."""
    return merge_release_controls("lot", records, decisions)


def merge_release_controls(
    kind: str, records: pd.DataFrame, decisions: pd.DataFrame | None, *, add_missing: bool = True,
    default_flag: bool | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    keys = RELEASE_KEYS[kind]
    columns = [*keys, "flag"]
    source = _release_keys(records, kind)
    if decisions is None:
        history = pd.DataFrame(columns=columns)
    else:
        if set(columns) - set(decisions.columns):
            raise ValueError("Incomplete Yield release decisions")
        history = _release_keys(decisions, kind).reindex(columns=columns)
        if history.duplicated(keys).any():
            raise ValueError("Duplicate Yield release decisions")
    if add_missing:
        new_keys = source[keys].drop_duplicates()
        existing = set(history[keys].itertuples(index=False, name=None))
        unseen = [key not in existing for key in new_keys.itertuples(index=False, name=None)]
        additions = new_keys.loc[unseen].assign(flag=(kind == "lot" if default_flag is None else default_flag))
        if history.empty:
            history = additions.reset_index(drop=True)
        elif not additions.empty:
            history = pd.concat([history, additions], ignore_index=True)
    effective = source.drop(columns="flag", errors="ignore").merge(
        history, on=keys, how="left", validate="many_to_one", sort=False,
    )
    return effective, history


class YieldAlertStore(Protocol):
    def read_product(self, product: str, kind: str) -> dict | None: ...
    def is_product_absent(self, product: str, kind: str) -> bool: ...
    def write_product(self, product: str, kind: str, records: pd.DataFrame | None,
                      metadata: dict) -> bool: ...
    def source_signature(self, kind: str) -> str: ...


@dataclass(frozen=True)
class PublishedYieldAlerts:
    status: str
    records: pd.DataFrame
    metadata: dict
    release_records: pd.DataFrame | None = None
    release_evidence: bool = False


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str,
                                     allow_nan=False).encode()).hexdigest()


def _utc_timestamp(value: object) -> pd.Timestamp:
    """Legacy source health uses naive server-local (Asia/Shanghai) timestamps."""
    timestamp = pd.to_datetime(value, errors="coerce")
    if pd.isna(timestamp):
        return pd.NaT
    if timestamp.tz is None:
        timestamp = timestamp.tz_localize("Asia/Shanghai")
    return timestamp.tz_convert("UTC")


class YieldAlertResults:
    def __init__(self, store: YieldAlertStore, *, policy_signature: Callable[[str], str],
                 ttl_seconds: int | Callable[[], int], clock: Callable[[], datetime] | None = None,
                 lot_factory_mapping: Callable[[], Mapping[str, str]] | None = None,
                 lot_ids_for_product: Callable[[str], Sequence[str] | None] | None = None) -> None:
        self.store = store
        self.policy_signature = policy_signature
        self.ttl_seconds = ttl_seconds
        self.clock = clock or (lambda: datetime.now().astimezone())
        self.lot_factory_mapping = lot_factory_mapping or (lambda: {})
        self.lot_ids_for_product = lot_ids_for_product or (lambda _: None)

    def _lot_scope(self, product: str) -> str | None:
        lot_ids = self.lot_ids_for_product(product)
        return ",".join(sorted(set(lot_ids))) if lot_ids is not None else None

    def publish(self, product: str, kind: str, records: Sequence[Mapping], *,
                reference_date: date, coverage_start: str, coverage_end: str,
                has_data: bool, health: Mapping, calculation_signature: str,
                lot_reference_date: str | None = None) -> bool:
        required_columns = RESULT_COLUMNS[kind]
        columns = required_columns + (["is_current", "lot_ids"] if kind == "trend" else LOT_ATTRIBUTION_COLUMNS)
        lot_scope = self._lot_scope(product)
        allowed_lots = set(lot_scope.split(",")) if lot_scope is not None else None
        rows = []
        for record in records:
            if missing := set(required_columns) - record.keys():
                raise ValueError(f"Yield result columns missing: {sorted(missing)}")
            row = {key: record[key] for key in required_columns}
            if kind == "lot":
                if allowed_lots is not None and row[LOT_RELEASE_KEYS[0]] not in allowed_lots:
                    raise ValueError("Yield result contains a Lot outside its configured scope")
                row.update({key: record.get(key) for key in LOT_ATTRIBUTION_COLUMNS})
            if kind == "trend":
                if record.get("is_current", True) not in (True, False):
                    raise ValueError("Invalid current trend marker")
                row["is_current"] = bool(record.get("is_current", True))
                row["lot_ids"] = record.get("lot_ids")
            if isinstance(row.get("rules"), (list, tuple)):
                row["rules"] = json.dumps(row["rules"], ensure_ascii=False)
            rows.append(row)
        frame = pd.DataFrame(rows, columns=columns)
        rows = frame.astype(object).where(frame.notna(), None).to_dict("records")
        frame = pd.DataFrame(rows, columns=columns)
        if rows and not has_data:
            raise ValueError("Alert rows require a nonempty source")
        if pd.Timestamp(coverage_start) > pd.Timestamp(coverage_end):
            raise ValueError("Invalid Yield result coverage")
        metadata = {
            "schema_version": RESULT_SCHEMA_VERSION, "product": product, "kind": kind,
            "reference_date": reference_date.isoformat(), "coverage_start": coverage_start,
            "coverage_end": coverage_end, "has_data": bool(has_data), "row_count": len(frame),
            "source_status": str(health.get("status", "unknown")),
            "source_refreshed_at": str(health.get("refreshed_at", "")),
            "source_start": str(health.get("source_start", "")),
            "source_end": str(health.get("source_end", "")),
            "policy_signature": self.policy_signature(product),
            "calculation_signature": calculation_signature, "status": "ready",
        }
        if lot_scope is not None:
            metadata["lot_scope"] = lot_scope
        if kind == "lot" and lot_reference_date is not None:
            metadata["lot_reference_date"] = date.fromisoformat(lot_reference_date).isoformat()
        if metadata["source_status"] != "fresh":
            return self.mark_failed(product, kind, reference_date, "YIELD_SOURCE_NOT_CURRENT")
        if pd.isna(_utc_timestamp(metadata["source_refreshed_at"])):
            raise ValueError("Yield source refresh time is required")
        metadata["fingerprint"] = _digest({"metadata": metadata, "records": rows})
        metadata["generated_at"] = self.clock().isoformat()
        return self.store.write_product(product, kind, frame, metadata)

    def mark_failed(self, product: str, kind: str, reference_date: date, error_code: str) -> bool:
        metadata = {"status": "failed", "attempt_date": reference_date.isoformat(),
                    "error_code": error_code}
        metadata["fingerprint"] = _digest(metadata)
        metadata["attempted_at"] = self.clock().isoformat()
        return self.store.write_product(product, kind, None, metadata)

    def publication_status(self, product: str, kind: str, frame: pd.DataFrame, meta: Mapping, *,
                           reference_date: date | None = None, check_freshness: bool = True) -> str:
        """Validate the publication before applying a consumer's selection window."""
        # A failed attempt overlays its diagnostics on the last successful metadata.
        # A retained generation can still satisfy a file-only query for its covered dates.
        retained = not check_freshness and meta.get("status") == "failed" and bool(meta.get("generated_at"))
        if meta.get("status") == "failed" and not retained:
            return "failed"
        required = {"schema_version", "product", "kind", "reference_date", "policy_signature",
                    "coverage_start", "coverage_end", "row_count", "has_data", "generated_at",
                    "source_status", "source_refreshed_at", "fingerprint"}
        if required - meta.keys() or (meta.get("status") != "ready" and not retained):
            raise ValueError("Incomplete Yield publication metadata")
        if (meta["schema_version"] != RESULT_SCHEMA_VERSION or meta["product"] != product
                or meta["kind"] != kind or set(RESULT_COLUMNS[kind]) - set(frame.columns)
                or len(frame) != meta["row_count"] or meta["has_data"] not in (True, False)):
            raise ValueError("Invalid Yield publication payload")
        if meta.get("lot_scope") != self._lot_scope(product):
            return "stale"
        if not check_freshness:
            return "ready"
        stale = ((reference_date is not None and meta["reference_date"] != reference_date.isoformat())
                 or meta["policy_signature"] != self.policy_signature(product)
                 or meta["source_status"] != "fresh")
        now = pd.Timestamp(self.clock())
        if now.tz is None:
            now = now.tz_localize("Asia/Shanghai")
        ttl = self.ttl_seconds() if callable(self.ttl_seconds) else self.ttl_seconds
        for key in ("generated_at", "source_refreshed_at"):
            timestamp = _utc_timestamp(meta[key])
            age = (now.tz_convert("UTC") - timestamp).total_seconds() if pd.notna(timestamp) else -1
            stale |= age < 0 or age > ttl
        return "stale" if stale else "ready"

    def read(self, product: str, kind: str, reference_date: date, *,
             start_date: str | None = None, end_date: str | None = None,
             time_period: int | None = None, check_freshness: bool = True) -> PublishedYieldAlerts:
        payload = self.store.read_product(product, kind)
        if payload is None:
            return PublishedYieldAlerts("missing", pd.DataFrame(columns=RESULT_COLUMNS[kind]), {})
        frame, meta = payload["records"], payload["metadata"]
        status = self.publication_status(product, kind, frame, meta, reference_date=reference_date,
                                         check_freshness=check_freshness)
        if status != "ready":
            return PublishedYieldAlerts(status, frame, meta)
        trend_history = kind == "trend" and meta.get("release_schema_version") == 2
        select_week = kind == "lot" or trend_history
        monday = reference_date - timedelta(days=reference_date.weekday())
        required_start = monday - timedelta(days=7) if select_week else reference_date
        required_end = monday - timedelta(days=1) if select_week else reference_date
        if kind != "lot" and (time_period is not None or (
                not trend_history and (start_date is not None or end_date is not None))):
            raise ValueError("Explicit weekly selection requires published history")
        if time_period is not None:
            if isinstance(time_period, bool) or not isinstance(time_period, int) or time_period < 0:
                raise ValueError("Invalid Lot time period")
            if start_date is not None or end_date is not None:
                raise ValueError("Choose an explicit Lot window or time period")
            required_end = date.fromisoformat(str(meta.get("lot_reference_date", meta["coverage_end"])))
            required_start = required_end - timedelta(days=time_period)
        elif start_date is not None or end_date is not None:
            if start_date is None or end_date is None:
                raise ValueError("Selection needs both start and end dates")
            required_start, required_end = date.fromisoformat(start_date), date.fromisoformat(end_date)
            if required_start > required_end:
                raise ValueError("Invalid selection window")
            if trend_history and (required_start.weekday() != 0 or required_end.weekday() != 6
                                  or required_end >= monday):
                raise ValueError("Trend selection requires complete ended weeks")
        windows = [[pd.Timestamp(meta[key]).date().isoformat() for key in ("coverage_start", "coverage_end")]]
        if kind == "lot" and meta.get("release_schema_version") == 2:
            windows = meta.get("coverage_windows", windows)
        elif trend_history:
            windows = json.loads(meta["coverage_windows"])
        if not alert_window_is_covered(windows, required_start.isoformat(), required_end.isoformat()):
            return PublishedYieldAlerts("uncovered", frame, meta)
        if kind == "lot" and not frame.empty:
            times = pd.to_datetime(frame["入库时间"], format="%Y/%m/%d", errors="coerce")
            if times.isna().any():
                raise ValueError("Invalid published Lot event date")
            frame = frame.loc[(times >= pd.Timestamp(required_start))
                              & (times < pd.Timestamp(required_end) + pd.Timedelta(days=1))].reset_index(drop=True)
        if kind == "trend":
            frame = frame.loc[frame["period_scope"].isin(TREND_ALERT_SCOPES)].reset_index(drop=True)
        if trend_history:
            frame = frame.loc[frame["time_period"].between(required_start.strftime("%G-W%V"),
                                                          required_end.strftime("%G-W%V"))
                              & frame[TREND_HISTORY_ELIGIBLE].eq(True)]
        elif kind == "trend" and "is_current" in frame:
            if not frame["is_current"].isin([True, False]).all():
                raise ValueError("Invalid published current trend marker")
            frame = frame.loc[frame["is_current"].eq(True)].reset_index(drop=True)
        release_records = None
        release_evidence = False
        if kind == "lot" and meta.get("release_schema_version") == 2:
            if {"flag", LOT_HISTORY_INCOMPLETE} - set(frame):
                raise ValueError("Missing Yield release controls")
            release_records = frame.loc[frame["flag"].map(is_lot_released)
                                        & frame[LOT_HISTORY_INCOMPLETE].eq(False)].reset_index(drop=True)
            frame = release_records.drop(columns="flag")
            release_evidence = True
        elif trend_history:
            release_records = frame.loc[frame["flag"].map(is_lot_released)].reset_index(drop=True)
            frame = release_records.drop(columns="flag")
            release_evidence = True
        elif meta.get("release_schema_version") == 1:
            if not payload.get("controls_initialized") or "flag" not in frame:
                raise ValueError("Missing Yield release controls")
            effective, _ = merge_release_controls(kind, frame, payload["decisions"])
            release_records = effective.loc[effective["flag"].map(is_lot_released)].reset_index(drop=True)
            frame = release_records.drop(columns="flag")
            release_evidence = True
        columns = RESULT_COLUMNS[kind] + ([key for key in LOT_ATTRIBUTION_COLUMNS if key in frame] if kind == "lot" else [])
        return PublishedYieldAlerts("ready" if bool(meta["has_data"]) else "no_data",
            frame.reindex(columns=columns), meta, release_records, release_evidence)

    def source_signature(self, product: str, kind: str, reference_date: date, *,
                         start_date: str | None = None, end_date: str | None = None,
                         time_period: int | None = None) -> str:
        selection = {"start_date": start_date, "end_date": end_date, "time_period": time_period}
        result = self.read(product, kind, reference_date, **selection)
        return _digest({"file": self.store.source_signature(kind), "status": result.status,
                        "policy": self.policy_signature(product), "as_of": str(reference_date),
                        "trend_scopes": TREND_ALERT_SCOPES if kind == "trend" else (),
                        "selection": selection})
