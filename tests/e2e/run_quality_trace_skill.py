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
    app = create_app(clients_provider=lambda: (auth,))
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
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        )
        sample = _published_id()
        with _live_server(app, OUT / "api.json") as url:
            env = {
                name: os.environ[name]
                for name in ("SYSTEMROOT", "WINDIR", "TEMP", "TMP", "PATH")
                if name in os.environ
            }
            env.update(VIVO_TRACE_API_KEY=token, VIVO_TRACE_API_URL=url)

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
                        "--product",
                        "Z517",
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

            text = run("--sheet-id", sample, "--section", "both")
            assert calls and set(calls) == {ROUTE} and "SPC-CPK" in text and sample in text
            result["direct"] = {"requests": len(calls), "report_length": len(text)}
            packet = json.loads(
                run(
                    "--from-yield",
                    "--start-date",
                    "2026-11-16",
                    "--end-date",
                    "2026-12-13",
                    "--format",
                    "json",
                    "--section",
                    "both",
                )
            )
            assert calls[0] == "/api/v1/yield-traces" and ROUTE in calls and packet["queries"]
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
