"""Real browser → Streamlit report → authenticated API on owned loopback ports.

Run with python -m tests.e2e.run_quality_trace_browser [--published].
By default only the service dependency is simulated. The optional second run
reads local published SPC results and does not write ID values to evidence.
"""
from __future__ import annotations

import argparse
from base64 import b64encode
from datetime import date
from hashlib import sha256
from itertools import product as combinations
from io import BytesIO
import json
from pathlib import Path
import secrets

from openpyxl import Workbook

from api.anomaly.main import create_app
from api.anomaly.settings import ApiClient
from tests.e2e.run_z622_spc_browser import owned_run
from tests.e2e.test_anomaly_api_sheet_membership_e2e import _live_server

ROOT = Path(__file__).resolve().parents[2]


def _fixture(product, ids, sections, factories, domains, today, *, expand_lots=False):
    if expand_lots:
        from src.quality_trace_domain.application.history.service import query_lot_history

        return query_lot_history(
            product, ids["lot"],
            lookup_sheets=lambda p, lots: {lots[0]: [lots[0] + "01"]} if p == "Z517" else {},
            read_history=lambda batch: _fixture(product, batch, sections, factories, domains, today),
        )
    kind = "sheet" if ids["sheet"] else "lot"
    code = ids[kind][0]
    if code == "ERROR":
        raise ValueError("synthetic source detail")
    matches, coverage = [], []
    for section, module in combinations(sections, domains):
        kind = "sheet" if ids["sheet"] else "lot"
        code = ids[kind][0]
        trend = section == "trend_history"
        if (trend and module == "Q-Time") or (not trend and module.startswith("IQC_")):
            continue
        suffix = ("CPK" if module == "SPC" else "TREND") if trend else "OOS"
        factor = f"{module}-{suffix}"
        factory = "ARRAY"
        if module.startswith("IQC_"):
            factor, factory = module.replace("_", "-"), "OLED"
        elif module == "Q-Time":
            factor = "Q-Time-ARRAY"
        status = "no_match" if code == "EMPTY" else "partial" if code == "PARTIAL" else "hit"
        if module == "Q-Time":
            kind, code = "lot", ids["lot"][0] if ids["lot"] else ""
            if not code:
                status = "not_applicable"
        elif (trend or module == "SPC") and kind != "sheet":
            status = "not_applicable"
        coverage.append(dict(section=section, factor=factor, status=status,
                             reason="sheet_required" if status == "not_applicable" else ""))
        if status in {"hit", "partial"}:
            matches.append(dict(product=product, section=section, event_id=f"{product}-{factor}", factor=factor,
                                source="replay" if trend else "official",
                                matched_inputs=[{"type": kind, "id": code}], entity_type=kind,
                                entity_id=code, step_id="ABC", parameter="Measure", factory=factory,
                                evidence=[dict(measure="max", value=2, boundary="usl", limit=1)],
                                flag="MUST_NOT_LEAK"))
    return dict(matches=matches, coverage=coverage)


def _published_id() -> str:
    from src.inline_domain.application.spc.sheet_membership import SpcSheetMembershipUnavailable
    from src.inline_domain.application.spc.trace_members import WeeklyMembers
    from src.inline_domain.composition import (
        build_capability_alert_query, build_spc_sheet_membership_policy_signature,
        build_spc_sheet_membership_store,
    )
    from src.shared_kernel.infrastructure.api_workbook_cache import BoundedWorkbookCache, WorkbookVersionError

    reader = BoundedWorkbookCache()
    weekly = WeeklyMembers(build_spc_sheet_membership_store(), build_spc_sheet_membership_policy_signature("Z517"))
    for attempt in range(2):
        try:
            query = build_capability_alert_query("cpk", workbook_reader=reader)
            rows = query.read("Z517", date.today(), start_date="1900-01-01")["records"]
            for row in rows.to_dict("records"):
                try:
                    members = weekly.query.sheet_ids(
                        product="Z517", factory=row["factory"], step_id=row["step_id"],
                        parameter_name=row["param_name"], start_date=row["calendar_start"],
                        end_date=row["calendar_end"], expected_period_start=row["period_start"],
                        expected_period_end=row["period_end"], metric="cpk", expected_value=row["cpk"])
                except SpcSheetMembershipUnavailable:
                    continue
                if members:
                    return members[0][:11]
            break
        except WorkbookVersionError:
            if attempt:
                raise
    raise AssertionError("No published SPC input")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--published", action="store_true")
    published = parser.parse_args().published
    case = "published" if published else "synthetic"
    output = ROOT / "output/test-results/quality-trace" / case
    output.mkdir(parents=True, exist_ok=True)
    counts = output / "events.txt"
    counts.write_text("", encoding="ascii")
    token = secrets.token_urlsafe()
    allowed = ApiClient("trace-browser", sha256(token.encode()).hexdigest(),
                        ("Z517",) if published else ("Z517", "M678"), ("ARRAY", "OLED", "TP"),
                        ("SPC",) if published else ("SPC", "AOI_TT", "AOI_RS"))
    app = create_app(quality_service=None if published else _fixture,
                     enabled_products=lambda: list(allowed.products), clients_provider=lambda: [allowed])
    calls = []

    @app.middleware("http")
    async def count_calls(request, call_next):
        if request.url.path.startswith("/api/"):
            calls.append(request.url.path)
            with counts.open("a", encoding="ascii") as out:
                out.write("request\n")
        return await call_next(request)

    with BytesIO() as temporary:
        workbook = Workbook()
        workbook.active.append(["product", "lot_id", "sheet_id"])
        workbook.active.append([None, "001", "00000000002"])
        workbook.save(temporary)
        key = _published_id() if published else "00000000002"
        with _live_server(app, output / "api.json") as url:
            record = owned_run(
                ROOT / ("app/Home.py" if published else "tests/e2e/fixtures/quality_trace_app.py"), output,
                browser_script="tests/e2e/quality_trace_browser.js",
                environment_overrides={
                    "VIVO_TRACE_API_KEY": token, "VIVO_TRACE_API_URL": url,
                    "PYTHON_DOTENV_DISABLED": "1", "TRACE_E2E_OUTPUT": str(output),
                    "TRACE_E2E_XLSX": b64encode(temporary.getvalue()).decode("ascii"),
                    "TRACE_E2E_COUNTERS": str(counts), "TRACE_E2E_CASE": case,
                    "TRACE_E2E_SHEET": key,
                },
            )
    assert set(calls) == {"/api/v1/quality-traces/query"}
    assert record["cleaned"] and json.loads((output / "api.json").read_text())["cleaned"]
    print(f"{case}: browser passed, {len(calls)} trace calls, no other API calls, all listeners cleaned.")


if __name__ == "__main__":
    main()
