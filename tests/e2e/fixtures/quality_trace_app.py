"""Execute the real page and count full/fragment passes outside the browser."""
import os
from pathlib import Path
from runpy import run_path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from app.sections.quality_trace_domain.history import dashboard


def record(name: str) -> None:
    with Path(os.environ["TRACE_E2E_COUNTERS"]).open("a", encoding="ascii") as out:
        out.write(name + "\n")


if not getattr(dashboard._preview, "counted", False):
    preview = dashboard._preview

    def counted(*args):
        record("preview")
        return preview(*args)

    counted.counted = True
    dashboard._preview = counted

record("page")
run_path(str(ROOT / "app/pages/不良追溯分析.py"))
