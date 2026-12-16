"""The alert domain consumes published facts without owning their producers."""
import ast
import subprocess
import sys
from textwrap import dedent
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
    for script in (ROOT / "api").rglob("*.py"):
        assert not any(name.startswith(("app.", "streamlit.")) for name in imports(script)), script


def test_alert_pages_use_the_new_sections():
    for page in ("自动预警看板", "历史预警看板"):
        targets = set(imports(ROOT / f"app/pages/{page}.py"))
        assert any(name.startswith("app.sections.alert_domain.") for name in targets)
        assert not any(name.startswith("inline_domain.infrastructure.") for name in targets)


def test_automatic_page_never_initializes_chart_data_sources():
    targets = set(imports(ROOT / "app/pages/自动预警看板.py"))
    assert not any(name.endswith((".DatabaseManager", ".get_cached_step_description_map"))
                   for name in targets)


def test_live_consumers_do_not_use_offline_matrix_replay():
    for directory in (ROOT / "app", ROOT / "api", DOMAIN):
        for script in directory.rglob("*.py"):
            assert not any(name.startswith("tests.") for name in imports(script)), script


def test_workbook_and_matrix_consumers_run_without_presentation_frameworks():
    # A direct-import check cannot detect UI caches pulled in by workbook adapters.
    program = dedent("""
        from pathlib import Path
        from importlib import import_module
        import sys

        # Exercise lazy source imports in a fresh process without querying any source.
        for file in sorted(Path("src/alert_domain").rglob("*.py")):
            if file.stem != "__init__":
                import_module(".".join(file.with_suffix("").parts))

        from src.alert_domain import composition as alert
        from src.indicator_domain.composition import build_qtime_alert_results
        from src.inline_domain.composition import build_limit_alert_query, build_trend_alert_results
        from src.yield_domain.composition import build_yield_alert_results

        alert.build_published_alert_query()
        alert.build_public_event_query()
        alert.build_oos_monitor_service()
        alert.build_cpk_monitor_service()
        alert.build_cpm_monitor_service()
        alert.build_live_cpk_monitor_service(object(), object())
        build_limit_alert_query("spc")
        build_trend_alert_results("aoi_tt")
        build_yield_alert_results()
        build_qtime_alert_results()
        unexpected = sorted({"app", "api", "streamlit", "plotly", "fastapi"}.intersection(sys.modules))
        if unexpected:
            raise RuntimeError(f"Unexpected presentation imports: {unexpected}")
    """)
    subprocess.run([sys.executable, "-X", "utf8", "-c", program], cwd=ROOT, check=True, timeout=60)
