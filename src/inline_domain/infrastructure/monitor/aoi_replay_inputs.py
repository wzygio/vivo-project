"""Offline-only bounded reads. Never refresh manufacturing fact snapshots."""
from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from src.inline_domain.infrastructure.aoi_rs.snapshot_repository import AoiRsSnapshotRepository
from src.inline_domain.infrastructure.aoi_tt.aoi_tt_repository import _tt_station_rows
from src.inline_domain.infrastructure.shared.measurement_snapshot_repository import (
    InlineMeasurementSnapshotRepository,
)
from src.inline_domain.infrastructure.shared.rolling_snapshot import read_metadata
from src.inline_domain.infrastructure.shared.date_exclusion import apply_inline_date_exclusion
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.snapshot_paths import (
    aoi_rs_snapshot_directory, inline_measurement_directory, snapshot_component,
)

_TABLES = {
    "aoi_rs": ("dwd_imp_rs_code_xishu_fo_tzsbjx",
               "prod_code,factory,type_flag,step_id,rs_code,spec"),
    "aoi_tt": ("dwd_imp_dv_param_spec", "prod_code,step_id,param_name,usl,ucl"),
}


def read_specs(engine, product: str, scope: str) -> pd.DataFrame:
    """Current rules only. Require a small physical table with a known time field."""
    table, columns = _TABLES[scope]
    with engine.connect() as conn:
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = 10000"))
        metadata = conn.execute(text("""
            SELECT c.relkind, c.reltuples, c.relpages, a.attname,
                   format_type(a.atttypid,a.atttypmod) AS datatype
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
            WHERE n.nspname='mdw' AND c.relname=:table AND a.attnum>0
              AND NOT a.attisdropped AND NOT c.relhassubclass LIMIT 128
        """), {"table": table}).mappings().all()
        fields = {row["attname"]: row["datatype"] for row in metadata}
        if (not metadata or metadata[0]["relkind"] != "r"
                or not 0 < metadata[0]["reltuples"] <= 100_000
                or not 0 < metadata[0]["relpages"] <= 4096
                or not fields.get("interface_time", "").startswith("timestamp")
                or not set(columns.split(",")) <= fields.keys()
                or "work_order_type" in fields):
            raise ValueError("Unverified AOI specification source")
        # Table and projection are constants, never obtained from CLI arguments.
        specs = pd.read_sql(text(f"""
            SELECT {columns} FROM mdw.{table}
            WHERE prod_code=:product AND interface_time <= CURRENT_TIMESTAMP
            LIMIT 2501
        """), conn, params={"product": product})
    if specs.empty or len(specs) > 2500:
        raise ValueError("AOI specification coverage unavailable")
    for column in ("usl", "ucl", "spec"):
        if column in specs:
            specs[column] = pd.to_numeric(specs[column], errors="raise")
    return specs


def _source(path: Path, policy, loader, *, shared: bool):
    def signature():
        return read_metadata(path, policy, policy_file=shared)
    metadata = signature()
    if not metadata:
        raise ValueError("Unverified AOI snapshot")
    frame = loader(path)
    if signature() != metadata:
        raise ValueError("AOI snapshot changed")
    return frame, metadata


class ReplayInputs:
    """In-memory read-only port for the bounded T+1 report cutoffs of one product."""

    def __init__(self, product: str, scope: str, specs: pd.DataFrame, *, offline=False):
        self.specs = specs
        self.product = snapshot_component(product)
        self.scope = scope
        self.offline = offline
        self.factories = {"ARRAY", "OLED", "TP"}
        if offline and scope == "aoi_rs":
            self.factories.difference_update(ConfigLoader.get_aoi_rs_special_decoration_factories(product))
        self.forward = ConfigLoader.get_data_forward_policy()
        base = ConfigLoader.get_project_root() / "data"
        if scope == "aoi_tt":
            path = inline_measurement_directory(base) / f"inline_measurements_{product}.parquet"
            repo = InlineMeasurementSnapshotRepository
            sources = [_source(path, repo.SNAPSHOT_POLICY_VERSION, repo._read_snapshot, shared=True)]
        else:
            folder = aoi_rs_snapshot_directory(base)
            repo = AoiRsSnapshotRepository
            sources = [
                _source(folder / f"aoi_rs_{kind}_{product}.parquet", repo.SNAPSHOT_POLICY_VERSION,
                        loader, shared=False)
                for kind, loader in (("details", repo._read_details),
                                     ("pass_through", repo._read_pass_through))
            ]
        self.frames = []
        self.metadata = []
        for frame, metadata in sources:
            if not frame.prod_code.eq(product).all():
                raise ValueError("Snapshot product mismatch")
            frame = self.forward.shift_frame(frame, ("start_time",))
            if scope == "aoi_tt":
                frame = _tt_station_rows(frame)
            if offline:
                frame = frame.loc[frame.factory.isin(self.factories)]
            self.frames.append(apply_inline_date_exclusion(frame))
            self.metadata.append(metadata)
        self.version = hashlib.sha256(json.dumps([
            self.metadata, self.forward.signature, specs.to_json(), offline, sorted(self.factories),
            ConfigLoader.get_report_cutoff_policy().latest_day_time,
        ], sort_keys=True).encode()).hexdigest()

    def window(self, start: date, reference: date) -> list[pd.DataFrame]:
        offset = pd.Timedelta(days=self.forward.effective_days)
        cutoff = ConfigLoader.get_report_cutoff_policy().boundary(reference)
        for version in self.metadata:
            if (pd.Timestamp(version["covered_from"]) + offset > pd.Timestamp(start)
                    or (pd.Timestamp(version["covered_through"]) + offset).date() < reference):
                raise ValueError("AOI snapshot window unavailable")
        return [f.loc[f.start_time.between(pd.Timestamp(start), cutoff)].copy() for f in self.frames]
