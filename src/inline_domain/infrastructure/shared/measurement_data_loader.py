"""Reusable database adapter for the shared Inline measurement fact set."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING

import pandas as pd
from sqlalchemy import text

from src.inline_domain.infrastructure.shared.measurement_preprocessor import (
    EXCLUDED_MEASUREMENT_STEP_ID,
)

if TYPE_CHECKING:
    from src.shared_kernel.infrastructure.db_handler import DatabaseManager

logger = logging.getLogger(__name__)

MQC_PRODUCT_STEP_ID = "2120A"

FACTORY_TABLES = {
    "ARRAY": ("spc_tzbjx_array", "sheet_id", "sheet_start_time"),
    "OLED": ("spc_tzbjx_oled", "glass_id", "glass_start_time"),
    "TP": ("spc_tzbjx_tsp", "glass_id", "glass_start_time"),
}

RAW_MEASUREMENT_COLUMNS = [
    "factory",
    "prod_code",
    "start_time",
    "sheet_id",
    "lot_id",
    "step_id",
    "param_name",
    "site_name",
    "unit_id",
    "param_value",
]


def load_raw_measurements(
    db_manager: "DatabaseManager",
    start_date: str,
    end_date: str,
    prod_code: str,
) -> pd.DataFrame:
    """Load and normalize one product's measurements from all three factories."""
    if db_manager.engine is None:
        raise ValueError("Database engine is not initialized.")

    selects, params = build_measurement_selects()
    params.update(
        start_time=f"{start_date} 00:00:00",
        end_time=f"{end_date} 23:59:59",
        prod_code=prod_code,
    )
    try:
        result = pd.read_sql(text(" UNION ALL ".join(selects)), db_manager.engine, params=params)
    except Exception:
        logger.exception("Failed to load shared Inline measurements for %s", prod_code)
        raise

    result.columns = result.columns.str.lower()
    if result.empty:
        return pd.DataFrame(columns=RAW_MEASUREMENT_COLUMNS)

    normalized = result.reindex(columns=RAW_MEASUREMENT_COLUMNS).copy()
    normalized["start_time"] = pd.to_datetime(normalized["start_time"], errors="coerce")
    normalized["param_value"] = pd.to_numeric(normalized["param_value"], errors="coerce")
    return normalized.dropna(subset=["start_time"]).reset_index(drop=True)


def build_measurement_selects(
    factory_pairs: Mapping[str, Sequence[tuple[str, str]]] | None = None,
) -> tuple[list[str], dict[str, str]]:
    """Build standard factory selects with optional exact factory/station/parameter scope."""
    selects = []
    params = {"mqc_step_id": MQC_PRODUCT_STEP_ID, "excluded_step_id": EXCLUDED_MEASUREMENT_STEP_ID}
    product_join = "JOIN mdw.dwr_mes_productspec P ON T.product_spec = P.productspecname"
    mqc_as_of = ""
    end_operator = "<=" if factory_pairs is None else "<"
    if factory_pairs is not None:
        # Product mappings are current as of extraction, including late imports
        # for historical measurements. Existing rows may have no import time.
        product_join = """
            JOIN (
                SELECT DISTINCT productspecname, productcode
                FROM mdw.dwr_mes_productspec
                WHERE productcode = :prod_code
                  AND (COALESCE(interface_time, checkouttime, createtime) <= :mapping_as_of
                       OR COALESCE(interface_time, checkouttime, createtime) IS NULL)
            ) P ON T.product_spec = P.productspecname
        """
        mqc_as_of = "AND (update_time <= :mapping_as_of OR update_time IS NULL)"
    for factory, (table_name, id_column, time_column) in FACTORY_TABLES.items():
        pair_filter = ""
        pairs = ()
        if factory_pairs is not None:
            pairs = factory_pairs.get(factory, ())
            if not pairs:
                continue
            predicates = []
            for index, (step_id, param_name) in enumerate(pairs):
                step_bind = f"{factory.lower()}_step_{index}"
                param_bind = f"{factory.lower()}_param_{index}"
                predicates.append(f"(T.step_id = :{step_bind} AND T.param_name = :{param_bind})")
                params.update({step_bind: step_id, param_bind: param_name})
            pair_filter = "AND (" + " OR ".join(predicates) + ")"
        normal_station_filter = (
            "AND (T.step_id <> :mqc_step_id OR T.step_id IS NULL)"
            if factory == "OLED" else ""
        )
        product_routes = [(
            "P.productcode",
            product_join,
            normal_station_filter,
        )]
        if factory == "OLED" and (factory_pairs is None or any(step == MQC_PRODUCT_STEP_ID for step, _ in pairs)):
            # 2120A belongs to the PPID-mapped product even when its spec says MQC.
            product_routes.append((
                "M.prodcode",
                f"""JOIN (
                    SELECT DISTINCT ppid, prodcode
                    FROM eda.IMP_SPC_TZBJX_MQC
                    WHERE prodcode = :prod_code
                    {mqc_as_of}
                ) M ON T.ppid = M.ppid""",
                "AND T.step_id = :mqc_step_id",
            ))
        for product_column, route_join, station_filter in product_routes:
            selects.append(
                f"""
            SELECT
                '{factory}' AS factory,
                {product_column} AS prod_code,
                T.{time_column} AS start_time,
                T.{id_column} AS sheet_id,
                T.lot_id,
                T.step_id,
                T.param_name,
                T.site_name,
                T.unit_id,
                T.param_value
            FROM eda.{table_name} T
            {route_join}
            WHERE T.{time_column} >= :start_time
              AND T.{time_column} {end_operator} :end_time
              AND {product_column} = :prod_code
              AND (T.step_id <> :excluded_step_id OR T.step_id IS NULL)
              {station_filter}
              {pair_filter}
            """
            )

    return selects, params
