"""Run the production page using isolated snapshots and a private alert workbook."""
import os
from pathlib import Path
from runpy import run_path
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from app.manager.session_manager import SessionManager
from src.equipment_domain.infrastructure import data_loader
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure import db_handler

work = Path(os.environ["PARTS_TEST_DATA"])
config = ConfigLoader.get_equipment_config()
config["snapshot"]["directory"] = str(work)
resolve = ConfigLoader.get_domain_resource_path


def resource(domain, key, *args, **kwargs):
    if domain == "equipment_domain" and key in ("critical_parts_baseline", "parts_alerts"):
        return work / ("baseline.csv" if key == "critical_parts_baseline" else "alerts.xlsx")
    return resolve(domain, key, *args, **kwargs)


with (
    patch.object(ConfigLoader, "get_equipment_config", return_value=config),
    patch.object(ConfigLoader, "get_domain_resource_path", side_effect=resource),
    patch.object(SessionManager, "get_active_config", return_value={}),
    patch.object(db_handler, "DatabaseManager", return_value=object()),
    patch.object(data_loader, "_query_part_life_from_db", side_effect=AssertionError("offline only")),
):
    run_path(str(ROOT / "app/pages/关键备件报表.py"))
