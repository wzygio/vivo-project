"""Refresh CPK/CPM product histories from weekly populations and released SPC warnings."""

import argparse
from collections import Counter
from contextlib import ExitStack
from datetime import date, datetime
import json
from math import isclose
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from uuid import uuid4
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))


def plan_sheet(sheet, reader, metric, as_of):
    import pandas as pd
    from src.alert_domain.core.capability.capability_projects import project_rollup
    from src.alert_domain.core.capability.capability_trend import HISTORY_KEYS, normalize_capability_history
    from src.alert_domain.core.capability.cpk_summary import capability_summary_columns

    used = sheet.UsedRange
    if (used.Row, used.Column) != (1, 1):
        raise ValueError(f"Unexpected header position in {sheet.Name}")
    header, *rows = used.Value2
    product = sheet.Name.removesuffix(f" {metric.upper()}")
    source = pd.DataFrame(rows, columns=header)
    history = normalize_capability_history(source, metric=metric)
    if history.empty or not (history["产品"].eq(product) & history["厂别"].eq("ALL")
                             & history["监控类型"].eq("SPC")).all():
        raise ValueError(f"Unexpected scope in {sheet.Name}")
    ledger = reader.read_product(product)
    planned, _ = project_rollup(history, pd.DataFrame() if ledger is None else ledger,
                                metric=metric, as_of=as_of)
    retained = history.loc[history["周期类型"].ne("季度")].reset_index(drop=True)
    if not planned[HISTORY_KEYS].equals(retained[HISTORY_KEYS]):
        raise ValueError(f"Missing summary periods in {sheet.Name}")
    total, rate, passed, warning = capability_summary_columns(metric)[6:]
    edits, changed, fields = [], Counter(), Counter()
    indices = {field: header.index(field) for field in [total, rate, passed, warning]}
    if "统计口径" not in header:
        edits.append((1, len(header) + 1, "统计口径", "统计口径"))
        source["统计口径"] = None
    indices["统计口径"] = source.columns.get_loc("统计口径")
    indexed = planned.set_index(HISTORY_KEYS)
    quarters = []
    for number, row in enumerate(source.to_dict("records"), 2):
        if row["产品"] is None:
            continue
        key = tuple(str(row[field]).strip() for field in HISTORY_KEYS)
        if row["周期类型"] == "季度":
            quarters.append(number)
            changed["移除季度"] += 1
            continue
        target = indexed.loc[key]
        count = len(edits)
        for field, offset in indices.items():
            if pd.isna(target.get(field)):
                continue
            value = (float(target[field]) if field == rate else
                     str(target[field]) if field == "统计口径" else int(target[field]))
            same = same_rate(row[field], value) if field == rate else row[field] == value
            if same:
                continue
            edits.append((number, offset + 1, field, value))
            fields[field] += 1
        if len(edits) != count:
            changed[row["周期类型"]] += 1
    weekly = planned["周期类型"].eq("周度")
    return edits, quarters, {"changed": dict(changed), "changed_fields": dict(fields),
                   "weekly_before": int(retained.loc[weekly, warning].sum()),
                   "weekly_after": int(planned.loc[weekly, warning].sum())}


def same_rate(value, expected):
    if isinstance(value, str):
        text = value.strip()
        try:
            value = float(text[:-1]) / 100 if text.endswith("%") else float(text)
        except ValueError:
            return False
    return isinstance(value, (int, float)) and isclose(value, expected, abs_tol=1e-12, rel_tol=0)


def worksheet_cells(book):
    return {sheet.Name: (sheet.UsedRange.Formula, sheet.UsedRange.Value2) for sheet in book.Worksheets}


def verify_saved_workbook(before, after, plans, quarters):
    if list(before) != list(after):
        raise ValueError("Worksheet list changed")
    for name, (formulas, values) in before.items():
        saved_formulas, saved_values = after[name]
        edits = {(row, col): (field, value) for row, col, field, value in plans.get(name, [])}
        removed = set(quarters.get(name, ()))
        width = max([len(formulas[0]), *(col for _, col in edits)])
        if len(formulas) - len(removed) != len(saved_formulas) or width != len(saved_formulas[0]):
            raise ValueError(f"Worksheet dimensions changed in {name}")
        saved_row = -1
        for row, previous in enumerate(values, 1):
            if row in removed:
                continue
            saved_row += 1
            for col, old in enumerate(previous + (None,) * (width - len(previous)), 1):
                actual = saved_values[saved_row][col-1]
                formula = saved_formulas[saved_row][col-1]
                edit = edits.get((row, col))
                if edit is None:
                    matches = actual == old and formula == (formulas[row-1][col-1] if col <= len(previous) else None)
                else:
                    field, expected = edit
                    matches = same_rate(actual, expected) if field.endswith("达标率") else actual == expected
                    matches = matches and not (isinstance(formula, str) and formula.startswith("="))
                if not matches:
                    raise ValueError(f"Saved workbook differs from the plan in {name} at row {row}, column {col}")


def excel_worker(args):
    from src.inline_domain.infrastructure.spc.capability_workbook_writer import _excel_application

    from src.inline_domain.infrastructure.monitor.cpk_latest_excel_store import CpkLatestExcelStore
    from src.inline_domain.infrastructure.monitor.cpm_latest_excel_store import CpmLatestExcelStore

    cls = CpkLatestExcelStore if args.metric == "cpk" else CpmLatestExcelStore
    reader = cls(args.ledger, require_workbook=True)
    with _excel_application() as excel:
        excel.EnableEvents = False
        target = args._stage or args.summary
        book = excel.Workbooks.Open(str(target), ReadOnly=args._stage is None, UpdateLinks=0)
        changes = {}
        try:
            if args._stage is not None and book.ReadOnly:
                raise PermissionError("Staging workbook opened read-only")
            expected = worksheet_cells(book)
            plans, quarters = {}, {}
            for sheet in book.Worksheets:
                suffix = f" {args.metric.upper()}"
                if sheet.Name.endswith(suffix):
                    product = sheet.Name.removesuffix(suffix)
                    plans[sheet.Name], quarters[sheet.Name], changes[product] = plan_sheet(
                        sheet, reader, args.metric, args.as_of,
                    )
            if not plans:
                raise ValueError("Summary workbook has no matching product sheets")
            writing = args._stage is not None and (any(plans.values()) or any(quarters.values()))
            if writing:
                for name, edits in plans.items():
                    sheet = book.Worksheets(name)
                    for row, column, _field, value in edits:
                        sheet.Cells(row, column).Value2 = value
                    for number in reversed(quarters[name]):
                        sheet.Rows(number).Delete()
                book.Save()
        finally:
            book.Close(SaveChanges=False)
        if writing:
            verified = excel.Workbooks.Open(str(target), ReadOnly=True, UpdateLinks=0)
            try:
                verify_saved_workbook(expected, worksheet_cells(verified), plans, quarters)
            finally:
                verified.Close(SaveChanges=False)
    by_period = Counter()
    by_field = Counter()
    for product in changes.values():
        by_period.update(product["changed"])
        by_field.update(product["changed_fields"])
    return {"as_of": args.as_of.isoformat(), "products": changes, "changed": dict(by_period),
            "changed_fields": dict(by_field),
            "weekly_before": sum(item["weekly_before"] for item in changes.values()),
            "weekly_after": sum(item["weekly_after"] for item in changes.values())}


def header(path):
    with path.open("rb") as handle:
        return handle.read(4)


def run(args):
    from src.alert_domain.infrastructure.history.summary_workbook_store import _interprocess_lock
    from src.shared_kernel.infrastructure.file_lock import publication_lock

    with ExitStack() as stack:
        stack.enter_context(publication_lock(args.ledger))
        stack.enter_context(_interprocess_lock(args.summary))
        versions = {p: p.stat().st_mtime_ns for p in (args.ledger, args.summary)}
        command = [sys.executable, str(Path(__file__).resolve()), "--_worker",
                   "--metric", args.metric, "--ledger", str(args.ledger), "--summary", str(args.summary),
                   "--as-of", args.as_of.isoformat()]
        stage = None
        if args.apply:
            descriptor, raw = tempfile.mkstemp(prefix=f".{args.metric}-warnings-", suffix=".xlsx", dir=args.summary.parent)
            os.close(descriptor)
            stage = Path(raw)
            stack.callback(stage.unlink, missing_ok=True)
            shutil.copyfile(args.summary, stage)
            command += ["--_stage", str(stage)]
        child = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, check=True)
        report = json.loads(child.stdout)
        if any(path.stat().st_mtime_ns != version for path, version in versions.items()):
            raise RuntimeError("Ledger or summary changed during the refresh")
        report["applied"] = False
        if stage is not None and report["changed"]:
            if header(stage) != header(args.summary):
                raise ValueError("Staged workbook does not retain the source file format")
            suffix = datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid4().hex[:6]
            backup = args.summary.with_name(args.summary.name + f".before-warning-refresh-{suffix}.bak")
            try:
                with args.summary.open("rb") as source, backup.open("xb") as target:
                    shutil.copyfileobj(source, target)
                if any(path.stat().st_mtime_ns != version for path, version in versions.items()):
                    raise RuntimeError("Ledger or summary changed before replacement")
                os.replace(stage, args.summary)
            except (OSError, RuntimeError):
                backup.unlink(missing_ok=True)
                raise
            report.update(applied=True, backup=str(backup))
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metric", choices=["cpk", "cpm"], default="cpm")
    parser.add_argument("--ledger", type=Path)
    parser.add_argument("--summary", type=Path)
    parser.add_argument("--as-of", type=date.fromisoformat)
    parser.add_argument("--apply", action="store_true", help="Replace the workbook after verification")
    parser.add_argument("--_worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--_stage", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.ledger is None or args.summary is None:
        from src.shared_kernel.config import ConfigLoader

        args.ledger = args.ledger or ConfigLoader.get_domain_resource_path("inline_domain", "spc_cpk_cpm_decoration")
        args.summary = args.summary or ConfigLoader.get_domain_resource_path("inline_domain", f"{args.metric}_summary_workbook")
    args.ledger, args.summary = args.ledger.resolve(strict=True), args.summary.resolve(strict=True)
    if args.ledger == args.summary:
        parser.error("The ledger and summary must be distinct files")
    args.as_of = args.as_of or datetime.now(ZoneInfo("Asia/Shanghai")).date()
    report = excel_worker(args) if args._worker else run(args)
    print(json.dumps(report, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()
