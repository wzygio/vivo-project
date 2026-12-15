"""Offline browser regression with the configured local parts snapshots."""
import argparse
import json
from pathlib import Path
from shutil import copyfile
import sys
from tempfile import TemporaryDirectory

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from src.equipment_domain.config import get_equipment_runtime_config
from src.equipment_domain.infrastructure.data_loader import load_spec_baseline
from src.equipment_domain.infrastructure.fake_data import calculate_spec_signature
from src.shared_kernel.config import ConfigLoader
from tests.e2e.run_z622_spc_browser import owned_run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--legacy", action="store_true", help="Exercise migration from a stale snapshot")
    legacy_mode = parser.parse_args().legacy
    output = ROOT / "output/test-results/parts-freshness" / ("legacy" if legacy_mode else "current")
    output.mkdir(parents=True, exist_ok=True)
    runtime = get_equipment_runtime_config()
    with TemporaryDirectory(dir=output) as temp:
        work = Path(temp)
        baseline = work / "baseline.csv"
        copyfile(ConfigLoader.get_domain_resource_path("equipment_domain", "critical_parts_baseline"), baseline)
        specs = load_spec_baseline(baseline)
        signature = calculate_spec_signature(specs)
        real = f"part_life_snapshot_{signature}.parquet"
        fake = f"part_life_fabricated_{signature}.parquet"
        copyfile(runtime.snapshot_dir / real, work / real)
        copyfile(runtime.snapshot_dir / fake, work / fake)
        original = pd.read_parquet(work / fake)
        if legacy_mode:
            original.attrs.clear()
            original["glass_start_time"] -= pd.Timedelta(days=10)
            original.to_parquet(work / fake, index=False)
        record = owned_run(
            ROOT / "tests/e2e/fixtures/parts_freshness_app.py", output,
            browser_script="tests/e2e/parts_freshness_browser.js",
            environment_overrides={"PARTS_TEST_DATA": str(work)},
        )
        assert record["cleaned"]
        migrated = pd.read_parquet(work / fake)
        if legacy_mode:
            pd.testing.assert_frame_equal(
                migrated.drop(columns="glass_start_time"), original.drop(columns="glass_start_time"),
            )
        assert "last_advanced_at" in migrated.attrs
        end = pd.Timestamp.now()
        assert migrated.glass_start_time.between(end - pd.Timedelta(days=runtime.measurement_max_age_days), end).all()
        frames = [pd.read_csv(work / f"{name}.csv", dtype=str) for name in ("all", "pvd", "reload")]
        full, pvd, reload = frames
        pd.testing.assert_frame_equal(full, reload)
        pd.testing.assert_frame_equal(pvd, full[full["设备类型"] == "PVD"].reset_index(drop=True))
        assert len(full) > len(specs) and len(pvd) > 0
        assert (full["设备类型"] == "CVD").sum() == len(full) - len(specs)
        assert not {"时间类型", "原始测量值", "匹配参数名", "参数名称", "数据修饰"} & set(full)
        dates = pd.to_datetime(full["测量时间"], format="%Y-%m-%d")
        earliest = end.normalize() - pd.Timedelta(days=runtime.measurement_max_age_days - 1)
        assert dates.between(earliest, end).all(), dates.value_counts()
        assert full["测量值"].notna().all()
        counts = {"rows": len(full), "pvd": len(pvd), "dates": full["测量时间"].value_counts().to_dict(),
                  "columns": list(full.columns), "cleaned": record["cleaned"]}
        print(counts)
        (output / "summary.json").write_text(json.dumps(counts, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
