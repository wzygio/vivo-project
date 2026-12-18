"""Exercise real publication → HTTP → Streamlit → browser with synthetic points only."""
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import pandas as pd

from api.anomaly.main import create_app
from api.anomaly.settings import ApiClient
from src.quality_trace_domain.composition import build_concentration
from src.quality_trace_domain.infrastructure.concentration.publish import publish_inline
from src.quality_trace_domain.infrastructure.concentration.store import ConcentrationStore
from src.shared_kernel.config import ConfigLoader
from tests.e2e.run_z622_spc_browser import owned_run
from tests.e2e.test_anomaly_api_sheet_membership_e2e import _live_server

ROOT = Path(__file__).resolve().parents[2]


def selected(query, products, factories, day, size):
    assert query.defect_desc == "亮点 A&B"
    common = dict(product=products[0], factory="ARRAY", iso_week=query.start_date.strftime("%G-W%V"),
                  level="code", defect_group="EL", defect_desc=query.defect_desc)
    sheets = [f"Z{i:010d}" for i in range(9)]
    lot = dict(lot_id="Z00000000", selection="positive", sheet_ids=sheets)
    return [
        dict(common, kind="lot", warehousing_date=query.start_date.isoformat(), rate=.1, spec_limit=.05,
             lots=[lot]),
        dict(common, kind="trend", rate=.08, previous_rate=.04, rules=["周不良率上升"],
             lots=[lot, dict(lot_id="Z00000001", selection="none", sheet_ids=[])]),
    ], []


def verify_skill(tmp: Path, url: str, token: str, product: str, output: Path) -> None:
    env = {name: os.environ[name] for name in ("SYSTEMROOT", "WINDIR", "TEMP", "TMP", "PATH")
           if name in os.environ}
    isolated = tmp / "trace-concentration"
    shutil.copytree(ROOT / "skills/trace-concentration", isolated,
                    ignore=shutil.ignore_patterns("__pycache__", ".env"))
    (isolated / ".env").write_text(f"API_URL={url}\nAPI_KEY={token}\n", encoding="utf-8")
    scripts = isolated / "scripts"
    python = [sys.executable, "-I", "-S", "-B", "-X", "utf8"]
    target = tmp / "example"
    subprocess.run([*python, str(scripts / "query.py"), "--product", product,
                    "--from-yield", "--defect-desc", "亮点 A&B", "--factory", "ARRAY", "--module", "SPC",
                    "--output", str(target)],
                   check=True, env=env, cwd=tmp, timeout=35)
    data = target / "concentration.json"
    result = json.loads(data.read_text(encoding="utf-8"))
    assert result["input_count"] == 9 and result["complete"] and len(result["series"]) == 2
    assert result["traces"][0]["lots"][0]["lot_id"] == "Z00000000"
    assert [t["kind"] for t in result["traces"]] == ["lot", "trend"]
    subprocess.run([*python, str(scripts / "draw_report.py"), str(data), "again.html"],
                   check=True, env=env, cwd=tmp, timeout=20)
    report = (target / "report.html").read_text(encoding="utf-8")
    assert report == (tmp / "again.html").read_text(encoding="utf-8")
    assert report.count("<svg") == 2 and "CH-A" in report and "集中 · " in report
    assert "入库预警" in report and "亮点 A&amp;B" in report and report.count("Z0000000008") == 2
    assert "Z00000001" in report and "未选片" in report
    assert all(v not in report + data.read_text(encoding="utf-8") for v in [token, "MUST_NOT_LEAK", "flag"])
    assert 'href="#s0"' in report
    (output / "synthetic-report.html").write_text(
        report.replace("集中性分析</h1>", "集中性分析 · 模拟数据示例</h1>"), encoding="utf-8")


def main() -> None:
    output = ROOT / "output/test-results/concentration"
    output.mkdir(parents=True, exist_ok=True)
    counts = output / "events.txt"
    counts.write_text("", encoding="ascii")
    products = ConfigLoader.get_enabled_products(strict=True)
    token = secrets.token_urlsafe()
    principal = ApiClient("browser", sha256(token.encode()).hexdigest(), tuple(products), ("ARRAY",))
    with TemporaryDirectory(dir=output) as tmp:
        store = ConcentrationStore(Path(tmp))
        today = date.today()
        for product in products:
            facts = [dict(prod_code=product, factory="ARRAY", sheet_id=f"Z{i:010d}", param_name="Thickness",
                          step_id="11000", sheet_start_time=pd.Timestamp(today), param_value=value,
                          lsl=1., usl=11., main_eqp_type="CHAMBER", flag="MUST_NOT_LEAK",
                          main_process_unit_id="CH-A" if i < 6 else "CH-B")
                     for i in range(9) for value in ((3., 10.) if i < 6 else (5., 7.))]
            report = SimpleNamespace(raw_measurements_df=pd.DataFrame(facts))
            publish_inline(store, "spc", product, today, today, report)
        def lookup(product, lots):
            if product == products[0] and "Z00000000" in lots:
                return {"Z00000000": [f"Z{i:010d}" for i in range(9)]}
            return {}

        service = build_concentration(store, visible=lambda *_: True, lookup_sheets=lookup)

        def counted(*args, **kwargs):
            with counts.open("a", encoding="ascii") as f:
                f.write("query\n")
            return service(*args, **kwargs)

        app = create_app(concentration_service=counted, trace_service=SimpleNamespace(read=selected),
                         enabled_products=lambda: products,
                         clients_provider=lambda: [principal])
        with _live_server(app, output / "api.json") as url:
            record = owned_run(
                ROOT / "tests/e2e/fixtures/concentration_app.py", output,
                browser_script="tests/e2e/concentration_browser.js",
                environment_overrides={"VIVO_TRACE_API_KEY": token, "VIVO_TRACE_API_URL": url,
                                       "PYTHON_DOTENV_DISABLED": "1", "CONCENTRATION_COUNTERS": str(counts)},
            )
            verify_skill(Path(tmp), url, token, products[0], output)
    assert record["cleaned"] and json.loads((output / "api.json").read_text())["cleaned"]
    print("Browser passed. Temporary listeners and processes released.")


if __name__ == "__main__":
    main()
