"""Re-evaluate AOI target days offline, with no writes to the report workbooks."""
from __future__ import annotations

import argparse
from datetime import date, timedelta
from functools import lru_cache
from time import monotonic
from types import SimpleNamespace

import pandas as pd

from src.inline_domain.application.aoi_rs.aoi_rs_service import (
    evaluate_report_trend as rs_trend, _build_indicators,
)
from src.inline_domain.application.aoi_rs.decoration_service import prepare_aoi_rs_decoration
from src.inline_domain.application.aoi_tt.aoi_tt_service import evaluate_report_trend as tt_trend
from src.inline_domain.application.aoi_tt.decoration_service import prepare_aoi_tt_decoration
from src.inline_domain.application.aoi_tt.dtos import AoiTtQueryConfig
from src.inline_domain.application.shared.decorated_data import resolve_scope_decoration_path
from src.inline_domain.composition import build_trend_alert_results
from src.inline_domain.core.aoi_rs.aoi_rs_calculator import build_lot_point_df, build_sheet_point_df
from src.inline_domain.core.aoi_rs.aoi_rs_special_decoration import project_factory_scoped_details
from src.inline_domain.core.aoi_tt.aoi_tt_calculator import build_generated_particle_size_details
from src.inline_domain.core.shared.aoi_trace import day_index
from src.inline_domain.core.spc.spc_calculator import get_period_window_start
from src.inline_domain.infrastructure.aoi_tt.aoi_tt_repository import AoiTtRepository
from src.inline_domain.infrastructure.monitor.aoi_replay_inputs import ReplayInputs, read_specs
from src.inline_domain.infrastructure.monitor.aoi_trace_index import (
    digest, load_day, save_day, trace_directory,
)
from src.inline_domain.infrastructure.shared.alert_ledger_repository import load_alert_decisions
from src.shared_kernel.config import ConfigLoader


class Decisions:
    """Freeze the read-only decision set for a single product run."""

    def __init__(self, path):
        self.path = path
        self.signature = self.version()
        self.cached = lru_cache(maxsize=1)(load_alert_decisions)

    def version(self):
        # Opening a protected workbook can switch its physical size without
        # editing it. Replacements and saved decisions advance the write time.
        return self.path.stat().st_mtime_ns

    def load_alert_decisions(self, product_dir, file_name, product, keys):
        return self.cached(product_dir, file_name, product, tuple(keys)).copy()


def replay_day(inputs, decisions, reference, version, policy):
    product, scope = inputs.product, inputs.scope
    start = get_period_window_start(reference)
    frames = inputs.window(start, reference)
    common = dict(product_dir=decisions.path.parent, workbook_path=decisions.path, prod_code=product,
                  decoration_port=decisions, persist=False,
                  exempt_param_name_contains=ConfigLoader.get_auto_decoration_param_exemptions())
    if scope == "aoi_tt":
        # Apply the T+1 cutoff before the report's per-site/sheet reinspection selection.
        port = AoiTtRepository(SimpleNamespace(get_measurements=lambda *_: frames[0]),
                               SimpleNamespace(get_parameter_specs=lambda *_: inputs.specs))
        specs = port.get_tt_spec_limits(product)
        if specs.empty:
            raise ValueError("Missing TT specifications")
        raw = port.get_tt_details(AoiTtQueryConfig(prod_code=product, start_date=str(start),
                                                  end_date=str(reference)))
        if raw.empty:
            return _empty(inputs, reference, version, policy)
        current = prepare_aoi_tt_decoration(
            raw, specs, **common,
            special_factories=ConfigLoader.get_aoi_tt_special_decoration_factories(),
            decoration_window=ConfigLoader.get_aoi_tt_special_decoration_window(today=reference),
            sheet_spec_ratios=ConfigLoader.get_aoi_tt_special_decoration_sheet_ratios(),
        )
        # S/M/L/H rows never add a Sheet or participate in Total evaluation.
        details = build_generated_particle_size_details(current.tt_details_df, pd.DataFrame())
        evaluation = tt_trend(details, reference, version)
    else:
        raw, throughput = frames
        if raw.empty:
            return _empty(inputs, reference, version, policy)
        if throughput.empty:
            raise ValueError("Missing RS denominator")
        factories = ConfigLoader.get_aoi_rs_special_decoration_factories(product)
        window = ConfigLoader.get_aoi_rs_special_decoration_window(today=reference)
        if inputs.offline:
            # Other factories use unchanged parameter details and throughput.
            # Do not infer any part of a special factory's projection.
            if set(raw.factory).intersection(factories):
                raise ValueError("Unverified RS specification")
            evaluation = rs_trend(raw, throughput, _build_indicators(raw, inputs.specs), reference,
                                  (), window, version)
            return {**evaluation.attrs["aoi_membership"], "policy": policy, "source_version": version}
        result = prepare_aoi_rs_decoration(
            build_lot_point_df(raw, throughput), build_sheet_point_df(raw), inputs.specs,
            rs_details_df=raw, special_factories=factories, pass_through_df=throughput,
            decoration_window=window, sheet_spec_ratios=ConfigLoader.get_aoi_rs_special_decoration_sheet_ratios(),
            **common,
        )
        details = project_factory_scoped_details(raw, result.sheet_points_df, factories, decoration_window=window)
        evaluation = rs_trend(details, throughput, _build_indicators(raw, inputs.specs), reference,
                              factories, window, version)
    if evaluation.empty:
        return _empty(inputs, reference, version, policy)
    return {**evaluation.attrs["aoi_membership"], "policy": policy, "source_version": version}


def _empty(inputs, reference, version, policy):
    return day_index(inputs.product, inputs.scope, reference, pd.DataFrame(columns=["daily_evaluable"]),
                     pd.DataFrame(), policy, version)


def replay_product(inputs, start, end, root, *, force=False):
    scope, product = inputs.scope, inputs.product
    decisions = Decisions(resolve_scope_decoration_path(scope))
    policy = build_trend_alert_results(scope).policy
    version = digest(dict(inputs=inputs.version, decisions=decisions.signature, policy=policy,
                          factories=(ConfigLoader.get_aoi_tt_special_decoration_factories()
                                     if scope == "aoi_tt" else ConfigLoader.get_aoi_rs_special_decoration_factories(product)),
                          window=(ConfigLoader.get_aoi_tt_special_decoration_window()
                                  if scope == "aoi_tt" else ConfigLoader.get_aoi_rs_special_decoration_window()),
                          ratios=(ConfigLoader.get_aoi_tt_special_decoration_sheet_ratios()
                                  if scope == "aoi_tt" else ConfigLoader.get_aoi_rs_special_decoration_sheet_ratios()),
                          exemptions=ConfigLoader.get_auto_decoration_param_exemptions()))
    counts = dict(days=0, reused=0, events=0, gaps=0)
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        if not force or inputs.offline:
            try:
                previous = load_day(root, "replay", scope, product, str(day), policy)
                if ((not force and previous["source_version"] == version)
                        or (inputs.offline and previous.get("spec_source") == "current")):
                    counts["reused"] += 1
                    counts["events"] += len(previous["events"])
                    continue
            except (ValueError, KeyError, TypeError, OSError):
                pass  # Missing or invalid results are explicitly rebuilt offline.
        try:
            payload = replay_day(inputs, decisions, day + timedelta(days=1), version, policy)
            payload["factories"] = sorted(inputs.factories)
            payload["spec_source"] = "current"
            if inputs.offline:
                payload["spec_source"] = "verified_snapshot" if scope == "aoi_tt" else "standard_factories"
            if decisions.signature != decisions.version():
                raise ValueError("Decision ledger changed during replay")
            if any(not item["ids"] for item in payload["events"]):
                raise ValueError("Missing AOI membership evidence")
            save_day(root, "replay", payload)
            counts["days"] += 1
            counts["events"] += len(payload["events"])
        except (OSError, KeyError, TypeError, ValueError, RuntimeError) as exc:
            counts["gaps"] += 1
            print(product, scope, day, "unavailable", type(exc).__name__, flush=True)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--product", action="append")
    parser.add_argument("--scope", choices=["aoi_tt", "aoi_rs"])
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--days", type=int, default=28)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--offline", action="store_true",
                        help="TT verified specification snapshot, RS standard factories only")
    args = parser.parse_args()
    today = date.today()
    end = args.end or today - timedelta(days=today.weekday() + 1)
    enabled = ConfigLoader.get_enabled_products(strict=True)
    products = args.product or enabled
    if not set(products) <= set(enabled) or end >= today or not 1 <= args.days <= 28:
        parser.error("Expected enabled products and 1 to 28 completed target days")
    start = end - timedelta(days=args.days - 1)
    from src.shared_kernel.infrastructure.db_handler import DatabaseManager
    engine = None if args.offline else DatabaseManager().engine
    if not args.offline and engine is None:
        parser.error("Specification source unavailable")
    failed = False
    for product in products:
        for scope in ([args.scope] if args.scope else ["aoi_tt", "aoi_rs"]):
            began = monotonic()
            try:
                if args.offline:
                    from src.inline_domain.infrastructure.monitor.capability_metadata_snapshot import CapabilityMetadataSnapshot
                    specs = (CapabilityMetadataSnapshot().read_product(product)["specs"]
                             if scope == "aoi_tt" else pd.DataFrame())
                else:
                    specs = read_specs(engine, product, scope)
                inputs = ReplayInputs(product, scope, specs, offline=args.offline)
                counts = replay_product(inputs, start, end, trace_directory(), force=args.force)
                print(product, scope, counts, sorted(inputs.factories),
                      "limited" if args.offline else "current rules",
                      round(monotonic() - began, 2), flush=True)
                failed |= bool(counts["gaps"])
            except Exception as exc:
                print(product, scope, "unavailable", type(exc).__name__, flush=True)
                failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
