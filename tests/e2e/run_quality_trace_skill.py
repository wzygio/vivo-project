"""Run the copied Skill with isolated Python against real local published results."""

import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
from hashlib import sha256
from pathlib import Path

from api.anomaly.main import create_app
from api.anomaly.settings import ApiClient
from tests.e2e.run_quality_trace_browser import _published_id
from tests.e2e.test_anomaly_api_sheet_membership_e2e import _live_server

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "output/test-results/quality-trace/skill"
ROUTE = "/api/v1/quality-traces/query"


def main():
    token = secrets.token_urlsafe()
    auth = ApiClient(
        "portable-test",
        sha256(token.encode()).hexdigest(),
        ("Z517",),
        ("ARRAY", "OLED", "TP"),
        ("SPC", "AOI_TT", "AOI_RS", "Q-Time", "Yield"),
    )
    app = create_app(clients_provider=lambda: (auth,), enabled_products=lambda: ["Z517"])
    calls = []

    @app.middleware("http")
    async def count(request, call_next):
        if request.url.path.startswith("/api/"):
            calls.append(request.url.path)
        return await call_next(request)

    result = {}
    with tempfile.TemporaryDirectory() as root:
        cwd = Path(root)
        shutil.copytree(
            ROOT / "skills/trace-id-history",
            cwd / "trace-id-history",
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".env"),
        )
        sample = _published_id()
        with _live_server(app, OUT / "api.json") as url:
            env = {
                name: os.environ[name]
                for name in ("SYSTEMROOT", "WINDIR", "TEMP", "TMP", "PATH")
                if name in os.environ
            }
            (cwd / "trace-id-history" / ".env").write_text(
                f"API_URL={url}\nAPI_KEY={token}\n", encoding="utf-8"
            )

            def run(*args):
                calls.clear()
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-I",
                        "-S",
                        "-B",
                        "-X",
                        "utf8",
                        "trace-id-history/scripts/query.py",
                        *args,
                    ],
                    capture_output=True,
                    cwd=cwd,
                    env=env,
                    timeout=240,
                    check=False,
                )
                if proc.returncode not in (0, 2):
                    raise AssertionError("Isolated client failed")
                return proc.stdout.decode("utf8")

            text = run("--sheet-id", sample)
            assert calls and set(calls) == {ROUTE} and "SPC-CPK" in text and sample in text
            assert "ID 超规" in text and "趋势与批次关联" in text and "Z517" in text
            result["direct"] = {"requests": len(calls), "report_length": len(text)}
            filtered = json.loads(run("--sheet-id", sample, "--section", "trend_history",
                                      "--module", "SPC", "--format", "json"))["queries"][0]
            assert calls and set(calls) == {ROUTE}
            assert filtered["meta"]["product"] is None and filtered["meta"]["products"] == ["Z517"]
            assert filtered["meta"]["modules"] == ["SPC"] and filtered["meta"]["sections"] == ["trend_history"]
            assert filtered["matches"] and all(
                row["product"] == "Z517" and row["factor"].startswith("SPC-") and row["section"] == "trend_history"
                for row in filtered["coverage"] + filtered["matches"]
            )
            result["filtered"] = {"requests": len(calls), "events": len(filtered["matches"])}
            packet = json.loads(
                run(
                    "--from-yield",
                    "--product",
                    "Z517",
                    "--start-date",
                    "2026-11-16",
                    "--end-date",
                    "2026-12-13",
                    "--format",
                    "json",
                    "--module",
                    "SPC",
                    "--module",
                    "AOI_TT",
                )
            )
            assert calls[0] == "/api/v1/yield-traces" and ROUTE in calls and packet["queries"]
            assert all(set(q["meta"]["modules"]) == {"SPC", "AOI_TT"} and q["meta"]["product"] == "Z517"
                       for q in packet["queries"])
            assert all(event["source_refs"] for query in packet["queries"] for event in query["matches"])
            result["yield"] = {
                "requests": len(calls),
                "upstream": len(packet["traces"]),
                "targets": sum(q["summary"]["input_count"] for q in packet["queries"]),
                "events": sum(len(q["matches"]) for q in packet["queries"]),
                "complete": packet["complete"],
                "failed": [q["meta"]["failed_sources"] for q in packet["queries"]],
            }
    assert not cwd.exists() and json.loads((OUT / "api.json").read_text())["cleaned"]
    (OUT / "checks.json").write_text(json.dumps(result, indent=2), encoding="utf8")
    print(result)


if __name__ == "__main__":
    main()
