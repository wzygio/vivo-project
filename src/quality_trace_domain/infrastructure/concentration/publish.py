"""Project final report data once, with no source reads or point edits."""
from datetime import date
from typing import Any

import numpy as np
import pandas as pd

from src.indicator_domain.application.qtime.service import get_station_report_start
from src.inline_domain.application.spc.spc_service import exclude_cpm_cpk_parameters
from src.quality_trace_domain.infrastructure.concentration.store import ConcentrationStore
from src.shared_kernel.config import ConfigLoader

FACTORIES = ("ARRAY", "OLED", "TP")
COMMON = ["lookup", "carrier", "day", "step", "parameter", "value"]


def _scope(frame: pd.DataFrame, product: str, factory: str) -> pd.DataFrame:
    if frame.empty:
        return frame
    if not frame.prod_code.eq(product).all():
        raise ValueError("Report product mismatch")
    return frame.loc[frame.factory.eq(factory)]


def _project(rows: pd.DataFrame, factory: str, time: str, parameter: str,
             quantity: str) -> pd.DataFrame:
    carrier = rows["sheet_id"].astype("string").str.strip()
    valid = carrier.str.len().eq(11) if factory == "ARRAY" else (
        carrier.str.len().eq(12) & carrier.str.endswith(("1", "2")))
    data = pd.DataFrame({
        "lookup": carrier.str[:11], "carrier": carrier,
        "day": pd.to_datetime(rows[time]).dt.strftime("%Y-%m-%d"),
        "step": rows.step_id.astype("string"), "parameter": rows[parameter].astype("string"),
        "value": pd.to_numeric(rows[quantity], errors="raise"),
    })
    if data.isna().any().any() or not np.isfinite(data.value).all():
        raise ValueError("Incomplete concentration facts")
    return data.loc[valid]


def _spc(rows: pd.DataFrame, factory: str) -> pd.DataFrame:
    if rows.empty:
        return pd.DataFrame(columns=COMMON + ["chamber", "usl", "lsl"])
    data = _project(rows, factory, "sheet_start_time", "param_name", "param_value")
    # Main equipment fallback cannot establish a chamber.
    units = rows["main_process_unit_id"].astype("string").str.strip()
    chamber = units.where(rows["main_eqp_type"].eq("CHAMBER") & ~units.isin(["", "UNKNOWN"]))
    limits = rows.loc[data.index, ["usl", "lsl"]].apply(pd.to_numeric, errors="coerce")
    return data.assign(chamber=chamber.loc[data.index], usl=limits.usl, lsl=limits.lsl)


def _aoi(module: str, rows: pd.DataFrame, passes: pd.DataFrame, factory: str,
         specs: pd.DataFrame) -> pd.DataFrame:
    if module == "AOI_TT":
        if rows.empty:
            return pd.DataFrame(columns=COMMON)
        return _project(rows.loc[rows.particle_size.eq("Total")], factory, "start_time", "tt_name", "tt_qty")
    # Keep passage sparse. Never materialize the product of all carriers and RS codes.
    details = (_project(rows, factory, "start_time", "rs_code", "code_qty")
               if not rows.empty else pd.DataFrame(columns=COMMON))
    codes = details[["step", "parameter"]].drop_duplicates()
    if not specs.empty:
        catalog = (specs.loc[specs.factory.eq(factory), ["step_id", "rs_code"]]
                   .dropna().astype(str).rename(columns={"step_id": "step", "rs_code": "parameter"}))
        codes = pd.concat([codes, catalog.loc[catalog.parameter.ne("")]]).drop_duplicates()
    if not passes.empty and not codes.empty:
        selected = passes.loc[passes.step_id.astype(str).isin(codes.step)]
        passing = _project(selected.assign(code="", qty=0), factory, "start_time", "code", "qty")
        details = pd.concat([details, passing.drop_duplicates()], ignore_index=True)
    details.attrs["codes"] = codes.values.tolist()
    return details


def publish_inline(store: ConcentrationStore, scope: str, product: str, start: date,
                   end: date, report: Any) -> None:
    module = scope.upper()
    if module == "SPC":
        facts = exclude_cpm_cpk_parameters(report.raw_measurements_df,
                                            ConfigLoader.get_spc_capability_param_exemptions())
    else:
        facts = report.tt_details_df if module == "AOI_TT" else report.rs_details_df
    passes = report.pass_through_df if module == "AOI_RS" else pd.DataFrame()
    for factory in FACTORIES:
        selected = _scope(facts, product, factory).reset_index(drop=True)
        data = (_spc(selected, factory) if module == "SPC"
                else _aoi(module, selected, _scope(passes, product, factory), factory,
                          getattr(report, "spec_df", pd.DataFrame())))
        store.publish(product, module, factory, start, end, data)


def publish_qtime(store: ConcentrationStore, products: tuple[str, ...], shop: str,
                  reference: date, details: pd.DataFrame) -> None:
    """Use only displayed station-to-station hours. One observation per full Lot and path."""
    if not details.empty and not details.shop.eq(shop).all():
        raise ValueError("Q-Time shop mismatch")
    for product in products:
        rows = details if details.empty else details.loc[details.prodcode.eq(product)]
        data = pd.DataFrame(columns=COMMON + ["spec"])
        if not rows.empty:
            time = pd.to_datetime(rows.timekey.astype(str).str[:14], format="%Y%m%d%H%M%S")
            lots = rows.lot_id.astype("string").str.strip()
            data = pd.DataFrame({
                "lookup": lots.str[:9], "carrier": lots, "day": time.dt.strftime("%Y-%m-%d"),
                "step": rows.f_step.astype("string"), "parameter": rows.t_step.astype("string"),
                "value": pd.to_numeric(rows.wait_time, errors="coerce"),
                "spec": pd.to_numeric(rows.q_spec, errors="coerce"), "time": time,
            }).sort_values("time", kind="stable").drop_duplicates(
                ["step", "parameter", "carrier"]).drop(columns="time")
            if data[["carrier", "step", "parameter", "day"]].isna().any().any():
                raise ValueError("Missing Q-Time identity")
        store.publish(product, "Q-Time", shop, get_station_report_start(reference), reference, data)
