"""The alert domain consumes published facts without owning their producers."""
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOMAIN = ROOT / "src/alert_domain"


def imports(path):
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8-sig"))):
        if isinstance(node, ast.ImportFrom):
            for name in node.names:
                yield ((node.module or "") + "." + name.name).removeprefix("src.")
        elif isinstance(node, ast.Import):
            for name in node.names:
                yield name.name.removeprefix("src.")


def test_alert_domain_is_framework_independent_and_consumes_domains_at_its_edges():
    assert (DOMAIN / "composition.py").is_file()
    for path in DOMAIN.rglob("*.py"):
        for target in imports(path):
            package = target.split(".")[0]
            assert package not in {"app", "api", "streamlit", "fastapi", "plotly", "tools"}, (path, target)
            if path.relative_to(DOMAIN).parts[0] in {"core", "application"}:
                assert not package.endswith("_domain") or package == "alert_domain", (path, target)


def test_producers_do_not_depend_on_alert_consumers():
    for path in (ROOT / "src").rglob("*.py"):
        if path.is_relative_to(DOMAIN):
            continue
        assert not any(name.startswith("alert_domain.") for name in imports(path)), path


def test_matrix_scheduler_does_not_load_the_page_or_its_caches():
    path = ROOT / "api/inspection/matrix_warmup.py"
    targets = set(imports(path))
    assert any(name.startswith("alert_domain.composition.") for name in targets)
    assert not any(name.startswith(("app.", "streamlit.")) for name in targets)


def test_alert_pages_use_the_new_sections():
    for page in ("自动预警看板", "历史预警看板"):
        targets = set(imports(ROOT / f"app/pages/{page}.py"))
        assert any(name.startswith("app.sections.alert_domain.") for name in targets)
        assert not any(name.startswith("inline_domain.infrastructure.") for name in targets)
