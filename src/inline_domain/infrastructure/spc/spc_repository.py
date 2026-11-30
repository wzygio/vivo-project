"""SPC projection and the Z622 PDS source exception over shared preparation."""

from __future__ import annotations

import hashlib
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd
from sqlalchemy import text
from fr_file_decryption import decrypt_file, is_encrypted_file

from src.inline_domain.application.ports.measurement_snapshot import (
    MeasurementPreparationPort,
)
from src.inline_domain.application.spc.dtos import SpcQueryConfig
from src.inline_domain.core.aoi_tt.parameters import is_aoi_tt_parameter
from src.inline_domain.infrastructure.shared.measurement_snapshot_repository import (
    InlineMeasurementSnapshotRepository,
)
from src.inline_domain.infrastructure.shared.measurement_preprocessor import (
    EXCLUDED_MEASUREMENT_STEP_ID,
    MEASUREMENT_VALIDITY_SIGNATURE,
    filter_invalid_measurement_values,
)
from src.shared_kernel.snapshot_paths import inline_measurement_directory, snapshot_component
from src.shared_kernel.config import ConfigLoader
from src.inline_domain.infrastructure.shared.measurement_data_loader import (
    RAW_MEASUREMENT_COLUMNS,
    build_measurement_selects,
)
from src.inline_domain.infrastructure.shared.measurement_metadata_loader import load_parameter_specs
from src.inline_domain.infrastructure.shared.outlier_filter_rules import outlier_filter_input_signature
from src.inline_domain.infrastructure.shared.rolling_snapshot import read_metadata, publish_snapshots
from src.inline_domain.core.shared.measurement_correction import apply_spc_value_corrections

if TYPE_CHECKING:
    from src.shared_kernel.infrastructure.db_handler import DatabaseManager

Z622_PRODUCT = "Z622"
Z622_PDS_SOURCE_START = pd.Timestamp("2026-10-01")
Z622_SOURCE_POLICY = "z622-v2-array-pds-oled-tp"
Z622_ANALYSIS_POLICY = "z622-spc-native-specifications-tt-classification-v3"


def _monitoring_path() -> Path:
    return ConfigLoader.get_domain_resource_path("inline_domain", "spc_z622_monitoring")


def _z622_source_signature(lot_ids: tuple[str, ...] | None = None) -> str:
    if lot_ids is None:
        lot_ids = ConfigLoader.get_z622_pds_lot_ids()
    path = _monitoring_path()
    configuration = _z622_monitoring().sort_values(["factory", "step_id", "param_name"]).to_csv(index=False)
    digest = hashlib.sha256(configuration.encode("utf-8")).hexdigest()
    return f"{Z622_SOURCE_POLICY}:{','.join(lot_ids)}:{path.resolve()}:{digest}"


def _z622_monitoring() -> pd.DataFrame:
    """Read the maintained pair whitelist; absence/invalidity is an input failure."""
    path = _monitoring_path().resolve()
    stat = path.stat()
    return _read_z622_monitoring(str(path), f"{stat.st_mtime_ns}:{stat.st_size}").copy()


@lru_cache(maxsize=8)
def _read_z622_monitoring(source: str, signature: str) -> pd.DataFrame:
    path = Path(source)
    decrypted_path = None
    try:
        if is_encrypted_file(path):
            result = decrypt_file(
                path, output_dir=ConfigLoader.get_project_root() / "output" / "decrypted_files",
                strategy="excel-values",
            )
            decrypted_path = Path(result.output_path)
            path = decrypted_path
        frame = pd.read_excel(path, sheet_name="monitoring", dtype=str)
    finally:
        if decrypted_path is not None:
            decrypted_path.unlink(missing_ok=True)
    columns = ["factory", "step_id", "param_name", "data_type"]
    if frame.empty or not set(columns).issubset(frame.columns):
        raise ValueError("Z622 monitoring configuration is empty or missing columns")
    frame = frame[columns].copy()
    for column in columns:
        frame[column] = frame[column].astype("string").str.strip()
    if frame.isna().any().any() or frame.eq("").any().any():
        raise ValueError("Z622 monitoring configuration contains blank identities")
    frame["factory"] = frame["factory"].str.upper()
    frame["data_type"] = frame["data_type"].str.upper()
    if (not frame.factory.isin(["ARRAY", "OLED", "TP"]).all()
            or not frame.data_type.eq("SPC").all()
            or frame.step_id.eq(EXCLUDED_MEASUREMENT_STEP_ID).any()
            or frame.duplicated(["factory", "step_id", "param_name"]).any()):
        raise ValueError("Z622 monitoring configuration contains invalid or duplicate pairs")
    if not frame.factory.eq("ARRAY").any():
        raise ValueError("Z622 monitoring configuration contains no ARRAY pairs")
    return frame


def load_z622_measurements(
    db_manager: DatabaseManager, start_date: str, end_date: str, prod_code: str,
) -> pd.DataFrame:
    """Fetch monitored Z622 points from ARRAY PDS and the standard OLED/TP sources."""
    if prod_code != Z622_PRODUCT:
        raise ValueError("These measurement sources are restricted to Z622")
    lot_ids = ConfigLoader.get_z622_pds_lot_ids()
    signature = _z622_source_signature(lot_ids)
    monitoring = _z622_monitoring()
    factory_pairs = {
        factory: list(group[["step_id", "param_name"]].itertuples(index=False, name=None))
        for factory, group in monitoring.groupby("factory", sort=False)
    }
    standard_selects, standard_params = build_measurement_selects({
        factory: factory_pairs[factory] for factory in ("OLED", "TP") if factory in factory_pairs
    })
    start = pd.Timestamp(start_date).normalize()
    if not standard_selects:
        start = max(start, Z622_PDS_SOURCE_START)
    end = pd.Timestamp(end_date).normalize() + pd.Timedelta(days=1)
    if start >= end:
        empty = pd.DataFrame(columns=RAW_MEASUREMENT_COLUMNS)
        empty.attrs["z622_source_signature"] = signature
        return empty
    if db_manager.engine is None:
        raise ValueError("Database engine is not initialized")
    pair_predicates = []
    params = {
        "prod_code": Z622_PRODUCT, "mapping_as_of": pd.Timestamp.now().to_pydatetime(), **standard_params,
    }
    lot_predicates = []
    for i, lot_id in enumerate(lot_ids):
        parameter = f"lot_prefix_{i}"
        lot_predicates.append(f"p.glass_id LIKE :{parameter}")
        params[parameter] = lot_id + "%"
    for i, (step_id, param_name) in enumerate(factory_pairs["ARRAY"]):
        pair_predicates.append(f"(p.step_id = :step_{i} AND p.param_name = :param_{i})")
        params[f"step_{i}"] = step_id
        params[f"param_{i}"] = param_name
    lot_filter = " OR ".join(lot_predicates)
    pair_filter = " OR ".join(pair_predicates)
    pds_select = f"""
        SELECT 'ARRAY' AS factory, :prod_code AS prod_code,
               p.glass_start_time AS start_time, p.glass_id AS sheet_id,
               LEFT(p.glass_id, 9) AS lot_id, p.step_id, p.param_name, p.site_name,
               p.sub_equip_id AS unit_id, p.value AS param_value
        FROM eda.array_pds_result_t p
        WHERE p.glass_start_time >= :start_time
          AND p.glass_start_time < :end_time
          AND ({lot_filter})
          AND ({pair_filter})
    """
    standard_sql = text(" UNION ALL ".join(standard_selects))
    combined_sql = text(" UNION ALL ".join([pds_select, *standard_selects]))
    frames = []
    pair_columns = ["factory", "step_id", "param_name"]
    allowed = pd.MultiIndex.from_frame(monitoring[pair_columns])
    with db_manager.engine.connect().execution_options(postgresql_readonly=True) as connection:
        with connection.begin():
            connection.exec_driver_sql("SET LOCAL statement_timeout = '30s'")
            for day in pd.date_range(start, end, inclusive="left", freq="D"):
                day_end = min(day + pd.Timedelta(days=1), end)
                query_params = dict(params, start_time=day.to_pydatetime(), end_time=day_end.to_pydatetime())
                sql = standard_sql if day < Z622_PDS_SOURCE_START else combined_sql
                for chunk in pd.read_sql(sql, connection, params=query_params, chunksize=50000):
                    if chunk.empty:
                        continue
                    chunk = chunk.reindex(columns=RAW_MEASUREMENT_COLUMNS).copy()
                    chunk["start_time"] = pd.to_datetime(chunk["start_time"], errors="coerce")
                    chunk["param_value"] = pd.to_numeric(chunk["param_value"], errors="coerce")
                    pairs = pd.MultiIndex.from_frame(chunk[pair_columns])
                    is_array = chunk.factory.eq("ARRAY")
                    lot = chunk.loc[is_array, "sheet_id"].astype("string").str[:9]
                    chunk.loc[is_array, "lot_id"] = lot.astype(object)
                    valid = (chunk.prod_code.eq(prod_code) & chunk.start_time.ge(day) & chunk.start_time.lt(day_end)
                             & pairs.isin(allowed))
                    valid.loc[is_array] &= lot.isin(lot_ids) & (day >= Z622_PDS_SOURCE_START)
                    frames.append(filter_invalid_measurement_values(chunk.loc[valid]))
    if _z622_source_signature() != signature:
        raise ValueError("Z622 source configuration changed during source read")
    result = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=RAW_MEASUREMENT_COLUMNS)
    result.attrs["z622_source_signature"] = signature
    return result


class _Z622MeasurementSnapshotRepository(InlineMeasurementSnapshotRepository):
    """Use the shared lifecycle, binding cached facts to their PDS/config source."""

    def _matches_source(self, path: Path) -> bool:
        return read_z622_snapshot_metadata(path) is not None

    def _read_snapshot(self, snapshot_path: Path) -> pd.DataFrame:
        if not self._matches_source(snapshot_path):
            raise ValueError("Z622 snapshot belongs to another source configuration")
        return super()._read_snapshot(snapshot_path)

    def _covers_start(self, snapshot_path: Path, required_start: object) -> bool:
        return self._matches_source(snapshot_path) and super()._covers_start(snapshot_path, required_start)

    def _write_snapshot(
        self, snapshot_path: Path, measurements: pd.DataFrame, end_timestamp: pd.Timestamp,
        *, window_start: object | None = None,
    ) -> None:
        signature = measurements.attrs.get("z622_source_signature")
        if not signature or signature != _z622_source_signature():
            raise ValueError("Z622 source configuration changed before snapshot publication")
        publish_snapshots(
            [(snapshot_path, measurements, self.SNAPSHOT_POLICY_VERSION, end_timestamp, True)],
            window_start=window_start, extra_metadata={"z622_source_signature": signature},
        )


def read_z622_snapshot_metadata(path: Path) -> dict | None:
    """Return coverage only for the current Z622 measurement sources."""
    metadata = read_metadata(path, InlineMeasurementSnapshotRepository.SNAPSHOT_POLICY_VERSION, policy_file=True)
    if metadata is None or metadata.get("z622_source_signature") != _z622_source_signature():
        return None
    return metadata


def build_z622_measurement_repository(
    db_manager: DatabaseManager, snapshot_dir: Path | None = None,
) -> InlineMeasurementSnapshotRepository:
    """Compose the source exception without changing shared report calculations."""
    return _Z622MeasurementSnapshotRepository(
        snapshot_dir=snapshot_dir if snapshot_dir is not None else inline_measurement_directory(ConfigLoader.get_project_root() / "data"),
        db_manager=db_manager, measurement_loader=load_z622_measurements,
        measurement_corrector=apply_spc_value_corrections,
    )


class _Z622MetadataRepository:
    """Read the Z622 monitoring catalog and its own standard specifications."""

    def __init__(self, db_manager: DatabaseManager | None) -> None:
        self.db_manager = db_manager

    def get_parameter_catalog(self, prod_code: str) -> pd.DataFrame:
        if prod_code != Z622_PRODUCT:
            raise ValueError("PDS metadata is restricted to Z622")
        names = _z622_monitoring()["param_name"].str.upper().drop_duplicates(ignore_index=True)
        # The monitoring workbook selects raw inputs. AOI TT still checks the
        # matching product specification before using any of these parameters.
        return pd.DataFrame({
            "ref_param_name": names,
            "data_type": names.map(lambda name: "AOI" if is_aoi_tt_parameter(name) else "SPC"),
        })

    def get_parameter_specs(self, prod_code: str) -> pd.DataFrame:
        if prod_code != Z622_PRODUCT:
            raise ValueError("PDS metadata is restricted to Z622")
        if self.db_manager is None:
            raise ValueError("Z622 specifications require the standard database metadata source")
        return load_parameter_specs(self.db_manager, prod_code, known_before=pd.Timestamp.now())


def build_z622_metadata_repository(db_manager: DatabaseManager | None = None) -> _Z622MetadataRepository:
    return _Z622MetadataRepository(db_manager)


def spc_input_signature(project_root: Path, prod_code: str) -> str:
    """Track snapshots and rule changes before cached Sheet/capability computations."""
    path = inline_measurement_directory(project_root / "data") / (
        f"inline_measurements_{snapshot_component(prod_code)}.parquet"
    )
    parts = [
        MEASUREMENT_VALIDITY_SIGNATURE,
        outlier_filter_input_signature(),
        InlineMeasurementSnapshotRepository.SNAPSHOT_POLICY_VERSION,
        f"excluded-step={EXCLUDED_MEASUREMENT_STEP_ID}",
    ]
    if prod_code == Z622_PRODUCT:
        parts.append(Z622_ANALYSIS_POLICY)
        parts.append(_z622_source_signature())
    for source in [path, path.with_suffix(".policy")]:
        try:
            stat = source.stat()
            parts.append(f"{source.resolve()}:{stat.st_mtime_ns}:{stat.st_size}")
        except FileNotFoundError:
            parts.append(f"{source.resolve()}:missing")
    return "|".join(parts)


class SpcRepository:
    supports_shared_history_persistence = True

    """Expose the SPC data contract while delegating preparation to measurement."""

    def __init__(self, preparation: MeasurementPreparationPort) -> None:
        if preparation is None:
            raise ValueError("SPC repository requires a measurement preparation port")
        self._preparation = preparation

    def get_spc_measurements(
        self, config: SpcQueryConfig, force_refresh: bool = False
    ) -> pd.DataFrame:
        """Return the SPC projection prepared by the shared measurement pipeline."""
        return self._preparation.get_prepared_measurements(config, force_refresh)

    def get_spc_spec_limits(self, prod_code: str) -> pd.DataFrame:
        """Return the product spec limits prepared by the shared measurement pipeline."""
        return self._preparation.get_spec_limits(prod_code)
