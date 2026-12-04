"""Published Q-Time decisions consumed without loading measurements or a database."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta
import hashlib
import json
import logging
from typing import Protocol

import pandas as pd

from src.indicator_domain.core.qtime.decoration import QTIME_KEY_COLUMNS, normalize_qtime_flag
from src.indicator_domain.application.qtime.errors import QTimeDecorationAccessError
from src.shared_kernel.core.alert_history import alert_window_is_covered

QTIME_ALERT_COLUMNS = [
    "shop", "prodcode", "f_step", "t_step", "step_desc", "lot_id", "q_spec",
    "wait_time", "over_hours", "timekey",
]
QTIME_PUBLISHED_COLUMNS = [*QTIME_ALERT_COLUMNS, "flag"]
QTIME_SHOPS = ("ARRAY", "OLED", "TP")
QTIME_METADATA_COLUMNS = [
    "shop", "reference_date", "coverage_start", "coverage_end", "updated_at", "status",
    "source_status", "source_refreshed_at", "policy_signature", "alert_count", "product_count", "fingerprint",
]
UNAVAILABLE = "Q-Time 预警结果暂不可用，请更新对应报表后重试。"
logger = logging.getLogger(__name__)


class QTimeAlertStore(Protocol):
    def ensure_tables(self) -> bool: ...
    def read(self) -> dict[str, pd.DataFrame] | None: ...
    def save(self, shop: str, alerts: pd.DataFrame, products: pd.DataFrame, metadata: dict) -> None: ...
    def source_signature(self) -> str: ...


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, default=str).encode()).hexdigest()


def _released(value: object) -> bool:
    """Only an explicit false value is evidence of a release decision."""
    if pd.isna(value):
        return False
    return str(value).strip().lower() in {"false", "0", "0.0", "no", "n"}


class QTimeAlertResults:
    """Publish complete shop projections; readers never fill missing shops by querying."""

    def __init__(
        self, store: QTimeAlertStore, *, ttl_seconds: int | Callable[[], int],
        policy_signature: Callable[[], str] = lambda: "qtime-published-v1",
        clock: Callable[[], datetime] = datetime.now,
        decisions_provider: Callable[[], pd.DataFrame] | None = None,
        decision_signature: Callable[[], object] = lambda: None,
        legacy_policy_matches: Callable[[str], bool] | None = None,
    ) -> None:
        self.store = store
        self.ttl_seconds = ttl_seconds
        self.policy_signature = policy_signature
        self.clock = clock
        self.decisions_provider = decisions_provider
        self.decision_signature = decision_signature
        self.legacy_policy_matches = legacy_policy_matches

    def publish(
        self, shop: str, details: pd.DataFrame, alerts: pd.DataFrame,
        health: Mapping[str, str], reference_date: date, *, candidates: pd.DataFrame | None = None,
    ) -> None:
        if shop not in QTIME_SHOPS:
            raise ValueError("Unknown Q-Time publication shop")
        if health.get("status") != "fresh":
            # Stale input must never overwrite a successful result as current.
            raise ValueError("Q-Time publication requires fresh source data")
        if not alerts.empty and set(QTIME_ALERT_COLUMNS[1:]) - set(alerts):
            raise ValueError("Incomplete Q-Time alert projection")
        if not alerts.empty and ("flag" not in alerts or not alerts["flag"].map(_released).all()):
            raise ValueError("Q-Time publication requires explicit release decisions")
        saved = alerts.assign(shop=shop, flag=False).reindex(columns=QTIME_PUBLISHED_COLUMNS).copy()
        if candidates is not None and not candidates.empty:
            saved = candidates.assign(shop=shop).loc[:, QTIME_PUBLISHED_COLUMNS].copy()
        membership = (
            details[["prodcode", "step_desc", "lot_id", "timekey"]].drop_duplicates().copy()
            if not details.empty else pd.DataFrame(columns=["prodcode", "step_desc", "lot_id", "timekey"])
        )
        if candidates is not None and not candidates.empty:
            membership = pd.concat([membership, candidates[QTIME_KEY_COLUMNS]], ignore_index=True).drop_duplicates()
        previous_month = (reference_date.replace(day=1) - timedelta(days=1)).replace(day=1)
        metadata = {
            "shop": shop, "reference_date": reference_date.isoformat(),
            "coverage_start": previous_month.isoformat(), "coverage_end": reference_date.isoformat(),
            "updated_at": self.clock().isoformat(), "status": "success",
            "source_status": health["status"], "source_refreshed_at": health.get("refreshed_at", ""),
            "policy_signature": self.policy_signature(), "alert_count": len(alerts),
            "product_count": len(membership),
        }
        if candidates is not None:
            metadata["decision_schema"] = 2
            metadata["candidate_count"] = len(saved)
        metadata["fingerprint"] = _digest({
            "metadata": {key: value for key, value in metadata.items() if key != "updated_at"},
            "alerts": saved.astype(object).where(saved.notna(), None).to_dict("records"),
            "products": membership.to_dict("records"),
        })
        self.store.save(shop, saved, membership, metadata)

    def read(
        self, product: str, reference_date: date, *, shops: Sequence[str] = QTIME_SHOPS,
        step_descriptions: Sequence[str] = (), start_date: str | None = None,
        end_date: str | None = None, check_freshness: bool = True,
    ) -> dict:
        empty = pd.DataFrame(columns=QTIME_ALERT_COLUMNS)
        try:
            if not shops or set(shops) - set(QTIME_SHOPS):
                raise ValueError("Invalid Q-Time requested shops")
            sheets = self.store.read()
            if sheets is None or "__meta__" not in sheets:
                raise ValueError("Missing Q-Time publication")
            meta = sheets["__meta__"]
            decisions = None
            if meta.empty and set(QTIME_METADATA_COLUMNS).issubset(meta):
                initialized = all(
                    f"alerts_{shop}" in sheets and f"products_{shop}" in sheets
                    and sheets[f"alerts_{shop}"].empty and sheets[f"products_{shop}"].empty
                    and set(QTIME_ALERT_COLUMNS).issubset(sheets[f"alerts_{shop}"])
                    and {"prodcode", "step_desc", "lot_id", "timekey"}.issubset(sheets[f"products_{shop}"])
                    for shop in QTIME_SHOPS
                )
                if initialized:
                    return {"state": "ok", "records": empty, "alerts": empty.copy(),
                            "alert_factories": [], "message": "当前暂无预警记录。",
                            "metadata": {"status": "initialized", "total_lots": 0},
                            "release_records": pd.DataFrame(columns=QTIME_PUBLISHED_COLUMNS),
                            "release_evidence": False}
            monday = reference_date - timedelta(days=reference_date.weekday())
            start = pd.Timestamp(start_date or monday - timedelta(days=7)).normalize()
            end = (pd.Timestamp(end_date).normalize() + pd.Timedelta(days=1)
                   if end_date else pd.Timestamp(monday))
            if start >= end:
                raise ValueError("Invalid Q-Time publication display window")
            frames = []
            release_frames = []
            release_evidence = True
            lot_ids: set[str] = set()
            for shop in dict.fromkeys(shops):
                saved, products = sheets[f"alerts_{shop}"], sheets[f"products_{shop}"]
                if (set(QTIME_ALERT_COLUMNS) - set(saved)
                        or {"prodcode", "step_desc", "lot_id", "timekey"} - set(products)):
                    raise ValueError(f"Invalid Q-Time publication schema: shop={shop}")
                metadata = meta.loc[meta["shop"].eq(shop)]
                modern = len(metadata) == 1 and metadata.iloc[0].get("decision_schema") == 3
                uses_decisions = False
                check_window = modern and (start_date is not None or end_date is not None)
                if check_window or not saved.empty:
                    if len(metadata) != 1:
                        raise ValueError("Missing or duplicate Q-Time shop metadata")
                    row = metadata.iloc[0]
                    uses_decisions = row.get("decision_schema") == 2
                    expected_count = row["candidate_count"] if modern or uses_decisions else row.alert_count
                    if uses_decisions and ("flag" not in saved or int(saved["flag"].map(_released).sum()) != int(row.alert_count)):
                        raise ValueError("Invalid Q-Time published release count")
                    if (len(saved) != int(expected_count) or len(products) != int(row.product_count)
                            or row.status != "success" or row.source_status != "fresh"):
                        raise ValueError(f"Invalid Q-Time publication count/status: shop={shop}")
                    if modern and "flag" not in saved:
                        raise ValueError("Missing Q-Time flag in history")
                    if check_freshness and not saved.empty:
                        self._validate_freshness(row, reference_date, shop, modern or uses_decisions)
                    last_date = (end - pd.Timedelta(days=1)).date()
                    windows = (json.loads(row.coverage_windows) if modern else
                               [[pd.Timestamp(value).date().isoformat() for value in
                                 (row.coverage_start, row.coverage_end)]])
                    if not alert_window_is_covered(windows, start.date().isoformat(), last_date.isoformat()):
                        raise ValueError(
                            f"Insufficient Q-Time publication coverage: shop={shop} "
                            f"published={row.coverage_start}..{row.coverage_end} "
                            f"requested={start.date()}..{(end - pd.Timedelta(days=1)).date()}"
                        )
                if not saved.empty and not saved["shop"].eq(shop).all():
                    raise ValueError("Q-Time shop sheet contains another shop")
                if not modern and self.decisions_provider is not None and not saved.empty and "flag" in saved:
                    if decisions is None:
                        decisions = self.decisions_provider()
                    keys = saved[QTIME_KEY_COLUMNS].astype(str)
                    controls = decisions.set_index(QTIME_KEY_COLUMNS)["flag"]
                    flags = controls.reindex(pd.MultiIndex.from_frame(keys))
                    if uses_decisions and flags.isna().any():
                        raise ValueError("Missing Q-Time decision for a published candidate")
                    flags.index = saved.index
                    saved = saved.assign(flag=flags.where(flags.notna(), saved["flag"]).map(normalize_qtime_flag))
                if "flag" in saved:
                    excluded = saved.loc[saved["flag"].eq("Delete"), QTIME_KEY_COLUMNS].astype(str)
                    products = products.loc[~pd.MultiIndex.from_frame(products[QTIME_KEY_COLUMNS].astype(str))
                                            .isin(pd.MultiIndex.from_frame(excluded))]
                product_rows = products.loc[products["prodcode"].astype(str).eq(str(product))]
                product_times = pd.to_datetime(product_rows["timekey"].astype(str).str.slice(0, 14),
                                               format="%Y%m%d%H%M%S", errors="coerce")
                if product_times.isna().any():
                    raise ValueError("Invalid Q-Time published source time")
                product_rows = product_rows.loc[(product_times >= start) & (product_times < end)]
                if step_descriptions:
                    product_rows = product_rows.loc[product_rows["step_desc"].isin(step_descriptions)]
                lot_ids.update(product_rows["lot_id"].dropna().astype(str))
                selected = saved.loc[saved["prodcode"].astype(str).eq(str(product))].copy()
                if "flag" in saved:
                    selected = selected.loc[selected["flag"].map(_released)].copy()
                    selected["flag"] = False
                else:
                    release_evidence = False
                times = pd.to_datetime(selected["timekey"].astype(str).str.slice(0, 14),
                                       format="%Y%m%d%H%M%S", errors="coerce")
                if times.isna().any():
                    raise ValueError("Invalid Q-Time published event time")
                if step_descriptions:
                    selected = selected.loc[selected["step_desc"].isin(step_descriptions)]
                    times = times.reindex(selected.index)
                selected = selected.loc[(times >= start) & (times < end)]
                frames.append(selected)
                if "flag" in selected:
                    release_frames.append(selected.reindex(columns=QTIME_PUBLISHED_COLUMNS))
            records = pd.concat(frames, ignore_index=True).reindex(columns=QTIME_ALERT_COLUMNS)
            release_records = (pd.concat(release_frames, ignore_index=True)
                               if release_frames else pd.DataFrame(columns=QTIME_PUBLISHED_COLUMNS))
            state = "alert" if not records.empty else "ok"
            return {
                "state": state, "records": records, "alerts": records.copy(),
                "release_records": release_records, "release_evidence": release_evidence,
                "alert_factories": sorted(records["shop"].unique().tolist()), "message": "",
                "metadata": {"total_lots": len(lot_ids), "period_start": str(start.date()),
                             "period_end": str((end-pd.Timedelta(days=1)).date())},
            }
        except (KeyError, TypeError, ValueError, OSError, QTimeDecorationAccessError) as exc:
            logger.warning(
                "Q-Time published alerts unavailable: product=%s shops=%s reference_date=%s "
                "start_date=%s end_date=%s cause=%s: %s",
                product, tuple(shops), reference_date, start_date, end_date,
                type(exc).__name__, exc, exc_info=True,
            )
            return {"state": "error", "records": empty, "alerts": empty.copy(),
                    "alert_factories": [], "message": UNAVAILABLE, "metadata": {},
                    "release_records": pd.DataFrame(columns=QTIME_PUBLISHED_COLUMNS),
                    "release_evidence": False}

    def _validate_freshness(self, row, reference_date, shop, uses_decisions):
        if str(row.reference_date) != str(reference_date):
            raise ValueError(
                f"Q-Time publication reference date mismatch: shop={shop} "
                f"published={row.reference_date} requested={reference_date}"
            )
        policy_matches = row.policy_signature == self.policy_signature()
        if not policy_matches and not uses_decisions and self.legacy_policy_matches:
            policy_matches = self.legacy_policy_matches(row.policy_signature)
        if not policy_matches:
            raise ValueError(f"Q-Time publication policy changed: shop={shop}")
        now = pd.Timestamp(self.clock())
        if now.tzinfo is not None:
            now = now.tz_convert("Asia/Shanghai").tz_localize(None)
        ttl = self.ttl_seconds() if callable(self.ttl_seconds) else self.ttl_seconds
        for field in ("updated_at", "source_refreshed_at"):
            stamp = pd.Timestamp(row[field])
            if pd.isna(stamp):
                raise ValueError("Missing Q-Time publication time")
            if stamp.tzinfo is not None:
                stamp = stamp.tz_convert("Asia/Shanghai").tz_localize(None)
            age = (now - stamp).total_seconds()
            if age < 0 or age > ttl:
                raise ValueError("Expired Q-Time publication")

    def source_signature(self, product: str, reference_date: date, **selection) -> str:
        # Recheck validity outside the result cache so age expiry invalidates it.
        state = self.read(product, reference_date, **selection)["state"]
        return _digest((self.store.source_signature(), self.decision_signature(), self.policy_signature(),
                        str(reference_date), selection, state))
