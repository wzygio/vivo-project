"""Offline compatibility/performance smoke against the Z517 report window.

Requires existing verified local inputs. Uses no database manager or HTTP listener,
never publishes to data/ or writes decisions. Actual chamber history and special
RS projections are intentionally left to inspection and isolated fixtures.
"""
from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from types import SimpleNamespace

import pandas as pd

from src.indicator_domain.composition import build_qtime_service
from src.inline_domain.application.aoi_tt.decoration_service import prepare_aoi_tt_decoration
from src.inline_domain.application.aoi_tt.dtos import AoiTtQueryConfig
from src.inline_domain.application.shared.decorated_data import prepare_decorated_data, resolve_scope_decoration_path
from src.inline_domain.application.spc.dtos import SpcQueryConfig
from src.inline_domain.core.spc.spc_calculator import get_period_window_start
from src.inline_domain.infrastructure.aoi_tt.aoi_tt_repository import AoiTtRepository
from src.inline_domain.infrastructure.monitor.aoi_replay_inputs import ReplayInputs
from src.inline_domain.infrastructure.monitor.capability_metadata_snapshot import CapabilityMetadataSnapshot
from src.inline_domain.infrastructure.monitor.capability_snapshot_source import (
    SnapshotCapabilitySource, _NoTraceHistory, _Preparation, _SnapshotFacts, _StaticMetadata,
)
from src.quality_trace_domain.composition import build_concentration
from src.quality_trace_domain.infrastructure.concentration.publish import publish_inline, publish_qtime
from src.quality_trace_domain.infrastructure.concentration.store import ConcentrationStore
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.snapshot_paths import inline_measurement_directory

ROOT = Path(__file__).resolve().parents[2]
PRODUCT = "Z517"


def exercise(store, module, sheets, factories, end):
    service = build_concentration(store)
    chosen = tuple(dict.fromkeys(sheets.str[:11]))[:1000]
    assert chosen
    t = perf_counter()
    result = service((PRODUCT,), (module,), tuple(factories), chosen, end)
    elapsed = round(perf_counter()-t, 3)
    assert result["series"], (module, result["coverage"])
    assert all(c["status"] != "unavailable" for c in result["coverage"])
    print(module, "inputs", len(chosen), "series", len(result["series"]),
          "groups", sum(len(s["groups"]) for s in result["series"]), "seconds", elapsed,
          "bytes", len(json.dumps(result, default=str, allow_nan=False).encode()), flush=True)


def main():
    end = date.today()
    start = get_period_window_start(end)
    products = ConfigLoader.get_enabled_products(strict=True)
    assert PRODUCT in products
    fields = dict(prod_code=PRODUCT, start_date=str(start), end_date=str(end))
    meta = CapabilityMetadataSnapshot()
    metadata = _StaticMetadata(meta(PRODUCT))
    source = SnapshotCapabilitySource(inline_measurement_directory(ROOT / "data"), meta)
    points = source._snapshot_points(PRODUCT, pd.Timestamp(start), pd.Timestamp(end), pd.Timestamp(end))
    output = ROOT / "output/tmp"
    output.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory(dir=output) as temp:
        store = ConcentrationStore(Path(temp))
        preparation = _Preparation(_SnapshotFacts(points), metadata, _NoTraceHistory())
        prepared = preparation.get_prepared_measurements(SpcQueryConfig(**fields, data_type_filter="SPC"))
        final = prepare_decorated_data(prepared, preparation.get_spec_limits(PRODUCT), PRODUCT,
                                       "spc", persist=False)
        publish_inline(store, "spc", PRODUCT, start, end, final)
        exercise(store, "SPC", final.raw_measurements_df.sheet_id, ["ARRAY","OLED","TP"], end)

        port = AoiTtRepository(_SnapshotFacts(points), metadata)
        path = resolve_scope_decoration_path("aoi_tt")
        tt = prepare_aoi_tt_decoration(
            port.get_tt_details(AoiTtQueryConfig(**fields)), port.get_tt_spec_limits(PRODUCT),
            product_dir=path.parent, workbook_path=path, prod_code=PRODUCT, persist=False,
            exempt_param_name_contains=ConfigLoader.get_auto_decoration_param_exemptions(),
            special_factories=ConfigLoader.get_aoi_tt_special_decoration_factories(),
            decoration_window=ConfigLoader.get_aoi_tt_special_decoration_window(today=end),
            sheet_spec_ratios=ConfigLoader.get_aoi_tt_special_decoration_sheet_ratios(),
        )
        report = SimpleNamespace(tt_details_df=tt.tt_details_df.assign(particle_size="Total"))
        publish_inline(store, "aoi_tt", PRODUCT, start, end, report)
        exercise(store, "AOI_TT", report.tt_details_df.sheet_id, ["ARRAY","OLED","TP"], end)

        rs = ReplayInputs(PRODUCT, "aoi_rs", pd.DataFrame(), offline=True)
        rows, passes = rs.window(start, end)
        if not rows.empty:
            report = SimpleNamespace(rs_details_df=rows, pass_through_df=passes)
            publish_inline(store, "aoi_rs", PRODUCT, start, end, report)
            exercise(store, "AOI_RS", rows.sheet_id, sorted(rs.factories), end)
        else:
            print("AOI_RS no standard-factory rows in offline input")

        service = build_qtime_service(SimpleNamespace(engine=None))
        port = service._data_port
        for shop in ("ARRAY", "OLED"):
            snap = port._read_snapshot(shop, fresh_only=False)
            assert snap is not None
            port.fetch_details = lambda query: port._to_display_details(snap.frame, query)
            details = service.get_current_monitoring(
                shop=shop, step_descriptions=tuple(snap.frame.step_desc.unique()),
                as_of=end, initialize_decisions=False,
            ).details
            publish_qtime(store, tuple(products), shop, end, details)
            selected = details.loc[details.prodcode.eq(PRODUCT)]
            if not selected.empty:
                exercise(store, "Q-Time", selected.lot_id.str[:9] + "01", [shop], end)
            print(shop, "Q-Time projected", len(details))


if __name__ == "__main__":
    main()
