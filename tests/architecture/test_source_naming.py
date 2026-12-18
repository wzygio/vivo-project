"""File and import names follow the local roles in ARCHITECTURE.md."""

import ast
import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"
MODULE_NAME = re.compile(r"_?[a-z][a-z0-9]*(?:_[a-z0-9]+)*")


def test_source_modules_use_local_role_names() -> None:
    problems = []
    for path in sorted(SRC.rglob("*.py")):
        if path.name in {"__init__.py", "__main__.py"}:
            continue
        relative = path.relative_to(SRC)
        if not MODULE_NAME.fullmatch(path.stem):
            problems.append(f"{relative} needs a lower_snake_case name")
        if len(relative.parts) != 4:
            continue
        domain, layer, subject, _ = relative.parts
        if subject in {"shared", "ports", "repositories", "adapters"}:
            continue
        for prefix in (subject, f"{domain.removesuffix('_domain')}_{subject}"):
            if path.stem == prefix or path.stem.startswith(prefix + "_"):
                problems.append(f"{relative} repeats {prefix!r} in its own package")
                break
        if layer == "application" and path.name != "service.py":
            tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
            if any(
                isinstance(node, ast.ClassDef) and node.name.endswith("ReportService")
                for node in tree.body
            ):
                problems.append(f"{relative} should put the report entry in service.py")
    assert not problems, "\n".join(problems)


def test_runtime_imports_use_one_source_package_name() -> None:
    """A module imported by two names can have two sets of classes and caches."""
    packages = {path.name for path in SRC.iterdir() if (path / "__init__.py").is_file()}
    problems = []
    for directory in ("src", "app", "api", "tools"):
        for path in sorted((ROOT / directory).rglob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    targets = [item.name for item in node.names]
                elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
                    targets = [node.module]
                else:
                    continue
                for target in targets:
                    package, _, child = target.partition(".")
                    if package in packages:
                        problems.append(f"{path.relative_to(ROOT)}:{node.lineno} use src.{target}")
                    elif package == "src" and child and child.partition(".")[0] not in packages:
                        problems.append(f"{path.relative_to(ROOT)}:{node.lineno} unknown {target}")
    assert not problems, "\n".join(problems)
