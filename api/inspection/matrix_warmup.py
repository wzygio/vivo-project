"""Compute today's full alert matrix and publish a cross-process status snapshot."""
from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from datetime import date, datetime
import json
import logging
import os
from pathlib import Path
import sys
from uuid import uuid4

REPO_ROOT = Path(__file__).resolve().parents[2]
for import_path in (REPO_ROOT, REPO_ROOT / "src"):
    if str(import_path) not in sys.path:
        sys.path.insert(0, str(import_path))

from src.alert_domain.composition import warm_alert_matrix
from src.alert_domain.infrastructure.matrix.alert_matrix_snapshot import DailyMatrixSnapshot


def main(
    argv: Sequence[str] | None = None,
    *,
    loader: Callable | None = None,
    store: DailyMatrixSnapshot | None = None,
    log_dir: Path | None = None,
    reference_date: date | None = None,
    products: Sequence[str] | None = None,
    decision_path: Path | None = None,
) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Validate paths only; do not query data.")
    args = parser.parse_args(argv)
    target = store or DailyMatrixSnapshot()
    directory = log_dir or REPO_ROOT / "output/logs/alert_matrix_warmup"
    directory.mkdir(parents=True, exist_ok=True)
    target.path.parent.mkdir(parents=True, exist_ok=True)
    if args.check:
        return 0
    started = datetime.now()
    log_path = directory / f"{started:%Y%m%d-%H%M%S}-{uuid4().hex[:8]}.json"
    status = {"started_at": started.isoformat(), "status": "running"}
    log_path.write_text(json.dumps(status), encoding="utf-8")
    try:
        publication = warm_alert_matrix(
            snapshot=target, reference_date=reference_date or date.today(), products=products,
            loader=loader, decision_path=decision_path,
        )
        status.update(
            status="partial" if publication.failed_cells else "success", counts=publication.counts,
            failed_cells=publication.failed_cells, snapshot=str(target.path),
        )
        result = 1 if publication.failed_cells else 0
    except Exception as exc:
        # Do not persist driver messages, SQL or credentials in scheduler output.
        status.update(status="failed", error_type=type(exc).__name__)
        result = 2
    status["finished_at"] = datetime.now().isoformat()
    log_path.write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding="utf-8")
    if sys.stdout is not None:
        print(json.dumps(status, ensure_ascii=False))
    return result


if __name__ == "__main__":
    os.chdir(REPO_ROOT)
    # Scheduled execution writes only the structured, non-sensitive run report.
    logging.basicConfig(handlers=[logging.NullHandler()], force=True)
    raise SystemExit(main())
