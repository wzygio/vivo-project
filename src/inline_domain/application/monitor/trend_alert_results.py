"""Publish the daily AOI anomaly ledger and project current released alerts."""
from __future__ import annotations

from datetime import date, datetime
import hashlib
import json
from typing import Protocol

import pandas as pd

from src.inline_domain.core.shared.density_trend_alerts import DENSITY_TREND_POLICY_VERSION, EVALUATION_VALUE_COLUMNS
from src.inline_domain.core.shared.density_trend_ledger import LEDGER_SCHEMA, normalize_trend_rows, target_day
from src.inline_domain.core.shared.aoi_trace import day_index, verifies


class TrendResultStore(Protocol):
    def read(self, product: str) -> tuple[pd.DataFrame, dict] | None: ...
    def save(self, product: str, evaluation: pd.DataFrame, metadata: dict) -> None: ...
    def signature(self) -> str: ...


class TrendAlertResults:
    def __init__(self, store: TrendResultStore, *, scope: str, ttl_seconds: int,
                 policy: str, clock=None) -> None:
        if scope not in ("aoi_rs", "aoi_tt"):
            raise ValueError("Unsupported density trend scope")
        self.store, self.scope = store, scope
        self.ttl_seconds, self.policy = ttl_seconds, policy
        self.clock = clock or datetime.now

    def publish(self, product: str, reference_date: date, evaluation: pd.DataFrame) -> None:
        frame = evaluation.copy()
        required = ["prod_code", "factory", "step_id", "rs_code" if self.scope == "aoi_rs" else "tt_name", *EVALUATION_VALUE_COLUMNS]
        if frame.empty:
            frame = frame.reindex(columns=required)
        if set(required) - set(frame) or (not frame.empty and not frame.prod_code.astype(str).eq(product).all()):
            raise ValueError("Invalid trend evaluation publication")
        frame = normalize_trend_rows(frame[required], product, reference_date=reference_date)
        base = hashlib.sha256((str(reference_date) + self.policy + frame.to_json(date_format="iso")).encode()).hexdigest()
        membership = evaluation.attrs.get("aoi_membership")
        if membership is None and not frame.is_alert.any():
            membership = day_index(product, self.scope, reference_date, frame, pd.DataFrame(),
                                   self.policy, base)
        if membership is not None:
            membership = {**membership, "policy": self.policy}
            self._validate_membership(membership, frame, product, reference_date)
            frame.attrs["aoi_membership"] = membership
        fingerprint = hashlib.sha256((base + json.dumps(membership, sort_keys=True)).encode()).hexdigest()
        previous = self.store.read(product)
        now = pd.Timestamp(self.clock())
        if previous is not None:
            meta = previous[1]
            generated = pd.to_datetime(meta.get("generated_at"), errors="coerce")
            if (meta.get("decision_schema") == LEDGER_SCHEMA and meta.get("fingerprint") == fingerprint and pd.notna(generated)
                    and 0 <= (now - generated).total_seconds() < self.ttl_seconds
                    and (membership is None or not hasattr(self.store, "has_index")
                         or self.store.has_index(membership, meta))):
                return
        self.store.save(product, frame, {"product": product, "reference_date": str(reference_date),
            "policy": self.policy, "generated_at": now.isoformat(), "evaluation_count": len(frame),
            "evaluable_count": int(frame.daily_evaluable.sum()),
            "fingerprint": fingerprint, "status": "success"})

    def _validate_membership(self, membership: dict, frame: pd.DataFrame,
                             product: str, reference: date) -> None:
        hits = frame.loc[frame.is_alert].to_dict("records")
        indicator = "rs_code" if self.scope == "aoi_rs" else "tt_name"
        if (membership["scope"] != self.scope or membership["product"] != product
                or membership["target_date"] != target_day(reference)
                or len(hits) != len(membership["events"])):
            raise ValueError("AOI member scope mismatch")
        for item, row in zip(membership["events"], hits):
            if (item["factory"] != row["factory"] or item["step_id"] != row["step_id"]
                    or item["parameter"] != row[indicator] or not verifies(item, row)):
                raise ValueError("AOI member evidence mismatch")

    def read(self, product: str, reference_date: date) -> dict:
        payload = self.store.read(product)
        empty = {"state": "error", "records": pd.DataFrame(), "alerts": pd.DataFrame(),
                 "evaluation": pd.DataFrame(), "alert_factories": [],
                 "message": "趋势预警结果暂不可用，请更新对应报表后重试。", "metadata": {}}
        if payload is None:
            return empty
        frame, meta = payload
        generated = pd.to_datetime(meta.get("generated_at"), errors="coerce")
        age = (pd.Timestamp(self.clock()) - generated).total_seconds() if pd.notna(generated) else -1
        if (meta.get("status") != "success" or meta.get("product") != product
                or str(meta.get("reference_date")) != str(reference_date) or meta.get("policy") != self.policy
                or int(meta.get("row_count", -1)) != len(frame) or not 0 <= age <= self.ttl_seconds):
            return empty
        count, evaluable = int(meta["evaluation_count"]), int(meta["evaluable_count"])
        indicator = "rs_code" if self.scope == "aoi_rs" else "tt_name"
        if not 0 <= evaluable <= count or indicator not in frame:
            return empty
        current = frame.loc[frame.target_date.eq(target_day(reference_date))].copy()
        if current.is_alert.sum() > evaluable:
            return empty
        # A retained row can be normal or unavailable after a rerun. Only release
        # currently triggered items with an explicit False decision.
        current = current.loc[current.flag.ne("Delete")].copy()
        released = current.flag.eq(False)
        current["is_alert"] &= released
        current["daily_alert"] &= released
        columns = ["prod_code", "factory", "step_id", indicator, *EVALUATION_VALUE_COLUMNS]
        frame = current[columns] if count else current[columns].iloc[:0]
        rows = frame.loc[frame.is_alert].copy()
        return {"state": "no_data" if not count else "alert" if len(rows) else "ok",
                "records": rows, "alerts": pd.DataFrame(), "evaluation": frame,
                "alert_factories": sorted(rows["factory"].dropna().astype(str).unique().tolist()) if len(rows) else [],
                "message": "", "metadata": meta}

    def source_signature(self, product: str, reference_date: date) -> str:
        result = self.read(product, reference_date)
        return f"{self.store.signature()}:{self.policy}:{reference_date}:{result['state']}"


def trend_policy_signature(date_exclusion: object) -> str:
    return f"{DENSITY_TREND_POLICY_VERSION}:{date_exclusion!r}"
