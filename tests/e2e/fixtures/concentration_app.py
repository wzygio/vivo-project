"""Count real full runs and chart builds with the production page."""
import os
from pathlib import Path
from runpy import run_path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from app.sections.quality_trace_domain.concentration import dashboard


def record(event):
    with Path(os.environ["CONCENTRATION_COUNTERS"]).open("a", encoding="ascii") as f:
        f.write(event + "\n")


if not hasattr(dashboard.chart, "original"):
    original = dashboard.chart

    def counted(item):
        record("chart")
        return original(item)

    counted.original = original
    dashboard.chart = counted

record("page")
run_path(str(ROOT / "app/pages/集中性分析.py"))
