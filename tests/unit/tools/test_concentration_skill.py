"""Portable report generation and upstream selection safety."""
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

import pytest

from tests.unit.tools.test_portable_quality_trace import api

SKILL = Path(__file__).resolve().parents[3] / "skills/trace-concentration"


def yield_event(product="P", kind="lot", desc="亮点"):
    return dict(product=product, factory="OLED", kind=kind, iso_week="2026-W50", level="code",
                defect_group="EL", defect_desc=desc, rate=0.0123, spec_limit=0.01, previous_rate=0.008,
                warehousing_date="2026-12-08" if kind == "lot" else None, rules=[],
                lots=[dict(lot_id="000000000", sheet_ids=["00000000001"], selection="positive")])


@pytest.fixture
def cli(monkeypatch):
    root = SKILL / "scripts"
    monkeypatch.syspath_prepend(str(root))
    spec = importlib.util.spec_from_file_location("concentration_cli", root / "query.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    return script


@pytest.mark.parametrize("body", [
    None, "API_KEY=", 'API_KEY="invalid', "API_KEY=a\nAPI_KEY=b", "API_KEY=a\nUNKNOWN=b",
    "API_URL=https://user@host/\nAPI_KEY=a", "API_URL=http://host:99999\nAPI_KEY=a",
    "API_URL=http://host/api/v1\nAPI_KEY=a", "API_URL=\nAPI_KEY=a", "API_KEY=中文",
])
def test_only_skill_env_is_read_and_failures_are_safe(cli, monkeypatch, tmp_path, body):
    path = tmp_path / "skill" / ".env"
    path.parent.mkdir()
    monkeypatch.setattr(cli, "ENV_FILE", path)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("API_KEY=wrong-file", encoding="utf-8")
    monkeypatch.setenv("API_KEY", "wrong-process")
    monkeypatch.setenv("VIVO_TRACE_API_KEY", "wrong-process")
    monkeypatch.setenv("VIVO_TRACE_API_URL", "https://wrong.invalid")
    if body is not None:
        path.write_text(body, encoding="utf-8")
    with pytest.raises(cli.QueryError, match=r"\.env") as err:
        cli.access()
    assert "wrong" not in str(err.value) and "invalid" not in str(err.value)


def test_default_url_and_quoted_values(cli, monkeypatch, tmp_path):
    path = tmp_path / ".env"
    monkeypatch.setattr(cli, "ENV_FILE", path)
    path.write_text('# fixture\nAPI_KEY = "example#1=2" # comment', encoding="utf-8-sig")
    assert cli.access() == (cli.DEFAULT_ROOT, "example#1=2")
    path.write_text("API_URL=https://example.invalid/\nAPI_KEY=new#key", encoding="utf-8")
    assert cli.access() == ("https://example.invalid", "new#key")
    example = (SKILL / ".env.example").read_text(encoding="utf-8").splitlines()
    assert f"API_URL={cli.DEFAULT_ROOT}" in example and "API_KEY=" in example


@pytest.mark.parametrize("status", [200, 401, 307])
def test_isolated_distribution_uses_own_env_and_never_follows_redirects(tmp_path, status):
    def respond(route, payload):
        if route == "/api/v1/yield-traces":
            return 200, dict(meta=dict(period_start="a", period_end_exclusive="b", complete=True,
                                       failed_sources=[], has_more=False, next_cursor=None, returned_count=1),
                             data=[yield_event()])
        return status, dict(input_count=1, complete=True, series=[], coverage=[
            dict(product="P", module="SPC", factory="ARRAY", status="no_match",
                 start=None, end=None, matched_sheets=0)])

    env = {k: os.environ[k] for k in ("SYSTEMROOT", "WINDIR", "TEMP", "TMP") if k in os.environ}
    with TemporaryDirectory(dir=tmp_path) as work, api(respond) as (url, key, calls):
        isolated = Path(work) / "独立 Skill"
        shutil.copytree(SKILL, isolated, ignore=shutil.ignore_patterns("__pycache__", ".env"))
        (isolated / ".env").write_text(f"API_URL={url}\nAPI_KEY={key}\n", encoding="utf-8")
        proc = subprocess.run(
            [sys.executable, "-I", "-S", "-B", "-X", "utf8", str(isolated / "scripts/query.py"),
             "--from-yield", "--output", "report"],
            env=env, cwd=tmp_path, capture_output=True, encoding="utf-8", timeout=20)
        assert [c[:2] for c in calls] == [
            ("GET", "/api/v1/yield-traces"), ("POST", "/api/v1/quality-traces/concentration")]
        assert key not in proc.stdout + proc.stderr
        out = tmp_path / "report"
        if status == 200:
            assert proc.returncode == 0 and "无匹配" in proc.stdout
            for name in ("report.html", "concentration.json"):
                assert key not in (out / name).read_text(encoding="utf-8")
        else:
            assert proc.returncode == 1 and str(status) in proc.stderr and not out.exists()


def test_yield_deduplicates_by_product_and_carries_partial_pages(cli):
    def request(route, payload):
        assert route == "yield-traces"
        more = not payload.get("cursor")
        return {"meta": {"has_more": more, "next_cursor": "next" if more else None,
                         "complete": more, "period_start":"a", "period_end_exclusive":"b",
                         "failed_sources": [], "returned_count": 1},
                "data": [dict(yield_event("Z517"), lots=[dict(lot_id="000000000", selection="concentrated",
                            sheet_ids=["00000000001", "00000000002"])])]}

    ids, source = cli.from_yield(request, {})
    assert ids == {"Z517":["00000000001", "00000000002"]}
    assert not source["yield_complete"] and len(source["traces"]) == 2


def test_defect_name_and_all_yield_evidence_survive_paging_and_redraw(cli, monkeypatch, tmp_path):
    name = "亮点 A&B <特殊>"
    out = tmp_path / "report"
    monkeypatch.setattr(sys, "argv", ["query.py", "--from-yield", "--product", "P", "--factory", "ARRAY",
                                      "--defect-group", "EL", "--defect-desc", name, "--output", str(out)])
    submitted = []

    def fetch(route, params):
        if route == "yield-traces":
            assert params["defect_desc"] == name and params["defect_group"] == "EL" and "factory" not in params
            first = "cursor" not in params
            event = yield_event(kind="lot" if first else "trend", desc=name)
            if not first:
                event["lots"][0].update(sheet_ids=["00000000001", "00000000002"], selection="concentrated")
                event["lots"].append(dict(lot_id="000000009", selection="none", sheet_ids=[]))
                event["rules"] = ["A<script>"]
            event["private"] = "DO_NOT_EXPORT"
            return dict(data=[event], meta=dict(period_start="2026-12-07", period_end_exclusive="2026-12-14",
                        returned_count=1, complete=True, failed_sources=[], read_at="2026-12-16", has_more=first,
                        next_cursor="next" if first else None))
        submitted.append(params)
        return dict(input_count=2, complete=True, series=[], coverage=[dict(
            product="P", module="SPC", factory="ARRAY", start=None, end=None, status="no_match", matched_sheets=0)])

    monkeypatch.setattr(cli, "request", fetch)
    assert cli.main() == 0
    assert submitted == [dict(product="P", sheet_ids=["00000000001", "00000000002"], module=None, factory="ARRAY")]
    raw = (out / "concentration.json").read_text(encoding="utf-8")
    data = json.loads(raw)
    assert data["yield_filters"]["defect_desc"] == name and data["yield_complete"]
    assert [t["kind"] for t in data["traces"]] == ["lot", "trend"]
    assert data["traces"][1]["lots"][0]["sheet_ids"] == submitted[0]["sheet_ids"]
    html = (out / "report.html").read_text(encoding="utf-8")
    assert cli.render_report(data) == html
    assert html.index("入库预警") < html.index("查询覆盖范围")
    assert "DO_NOT_EXPORT" not in html + raw and "<script>" not in html
    assert html.count("00000000001") == 2
    for text in ("000000009", "00000000002", "未选片", "亮点 A&amp;B &lt;特殊&gt;", "1.23%",
                 "Lot 超规", "趋势超规", "2026-W50", "2026-12-08", "A&lt;script&gt;"):
        assert text in html


def test_manual_ids_reject_yield_filter_before_http(cli, monkeypatch, tmp_path):
    monkeypatch.setattr(sys, "argv", ["query.py", "--sheet-id", "00000000001", "--defect-desc", "亮点",
                                      "--output", str(tmp_path / "output")])
    monkeypatch.setattr(cli, "request", lambda *_: pytest.fail("unexpected HTTP request"))
    assert cli.main() == 1


@pytest.mark.parametrize("mode", ["none", "missing_lots", "partial", "mismatch", "blank"])
def test_defect_filter_only_handles_empty_partial_and_wrong_scope(cli, monkeypatch, tmp_path, mode):
    out = tmp_path / "report"
    monkeypatch.setattr(sys, "argv", ["query.py", "--defect-desc", "  " if mode == "blank" else "亮点",
                                      "--output", str(out)])

    def fetch(route, params):
        assert mode != "blank" and route == "yield-traces" and params["defect_desc"] == "亮点"
        event = yield_event(desc="暗点" if mode == "mismatch" else "亮点")
        event["lots"] = [] if mode == "missing_lots" else [
            dict(lot_id="000000000", selection="none", sheet_ids=[])]
        failures = [dict(product="Q", kind="trend", code="result_unavailable")] if mode == "partial" else []
        return dict(data=[event], meta=dict(period_start="a", period_end_exclusive="b", returned_count=1,
                    complete=not failures, failed_sources=failures, has_more=False, next_cursor=None))

    monkeypatch.setattr(cli, "request", fetch)
    code = cli.main()
    if mode in ("mismatch", "blank"):
        assert code == 1 and not out.exists()
        return
    assert code == (0 if mode == "none" else 2)
    html = (out / "report.html").read_text(encoding="utf-8")
    assert "未取得选片" in html and "该范围没有入库预警" not in html
    if mode == "missing_lots":
        assert "没有 Lot 清单" in html
    else:
        assert "000000000" in html and "未选片" in html
    if mode == "partial":
        assert "入库取号存在缺口" in html and "Q · 趋势超规" in html


def test_html_draws_counts_and_metrics_and_escapes_labels(cli):
    group = dict(count=6, share=0.67, label="<script>", decision="concentrated",
                 value=-0.1, cpk=-0.1, cpm=1, baseline=1.6)
    scope = dict(product="Z517", module="SPC", factory="OLED")
    series = dict(scope, step_id="A", parameter="</title><script>", dimension="week", period="",
                  unit="Glass", groups=[group, dict(group, label="W2", cpk=None, decision="insufficient")])
    data = dict(input_count=9, complete=False, coverage=[dict(scope, status="partial", start=None,
                end=None, matched_sheets=6, chamber_count=0)], series=[series])
    html = cli.render_report(data)
    assert "<svg" in html and "<rect" in html and "CPK" in html and "CPM" in html
    assert "覆盖不完整" in html and "证据不足" in html and "<script>" not in html


def test_large_selection_never_silently_splits(cli):
    with pytest.raises(ValueError):
        cli.select([str(n).zfill(11) for n in range(1001)])


def test_direct_cli_handles_partial_empty_and_protects_prior_output(cli, tmp_path, monkeypatch, capsys):
    target = tmp_path / "report"
    monkeypatch.setattr(sys, "argv", ["query.py", "--sheet-id", "00000000001",
                                      "--module", "Q-Time", "--output", str(target)])
    def fetch(route, payload):
        assert route == "quality-traces/concentration" and payload["sheet_ids"] == ["00000000001"]
        return dict(complete=False, input_count=1, series=[], coverage=[
            dict(product="P", module="Q-Time", factory="ARRAY", status="partial",
                 start=None, end=None, matched_sheets=0)])
    monkeypatch.setattr(cli, "request", fetch)
    assert cli.main() == 2
    before = (target / "report.html").read_text(encoding="utf-8")
    assert "入库预警" not in before and "00000000001" not in before
    summary = capsys.readouterr().out.strip()
    assert "部分结果" in summary and "覆盖不完整" in summary and "批次线索" in summary
    assert "无匹配" not in summary and "未见集中" not in summary
    assert summary in before
    assert cli.main() == 1 and (target / "report.html").read_text(encoding="utf-8") == before
    assert not capsys.readouterr().out


def test_empty_yield_never_submits_an_empty_batch(cli, monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(sys, "argv", ["query.py", "--from-yield", "--output", str(tmp_path/"report")])
    def fetch(route, payload):
        assert route == "yield-traces"
        return {"meta": {"has_more":False, "next_cursor":None, "returned_count":0,
                         "period_start":"a", "period_end_exclusive":"b", "complete":True,
                         "failed_sources":[]}, "data":[]}
    monkeypatch.setattr(cli, "request", fetch)
    assert cli.main() == 0
    summary = capsys.readouterr().out.strip()
    assert "未取得选片，未执行集中性查询" in summary
    report = (tmp_path / "report/report.html").read_text(encoding="utf-8")
    assert summary in report and "该范围没有入库预警" in report


@pytest.mark.parametrize(("decision", "expected"), [
    (None, "无匹配"),
    ("insufficient", "证据不足，无法判定集中性"),
    ("not_concentrated", "可判定组未见集中"),
])
def test_summary_distinguishes_empty_and_no_hits(cli, decision, expected):
    scope = dict(product="P", module="AOI_TT", factory="OLED")
    group = dict(count=3, share=1, label="D", decision=decision, value=0, baseline=None)
    item = dict(scope, step_id="A", parameter="TT", dimension="day", period="", unit="Glass", groups=[group])
    data = dict(input_count=3, complete=True, series=[item] if decision else [],
                coverage=[dict(scope, status="ok" if decision else "no_match", start=None, end=None,
                               matched_sheets=3 if decision else 0)])
    html = cli.render_report(data)
    assert expected in html and "集中组速查" in html and "查询覆盖范围" in html


def test_live_and_offline_deliver_identical_report_and_summary(cli, monkeypatch, tmp_path, capsys):
    scope = dict(product="P", module="SPC", factory="ARRAY")
    hit = dict(count=6, share=2/3, label="CH-A", decision="concentrated",
               value=0.41, cpk=0.41, cpm=0.414, baseline=1.521)
    other = dict(hit, label="CH-B", count=3, share=1/3, decision="not_concentrated",
                 value=1.521, cpk=1.521, cpm=1.521, baseline=0.41)
    item = dict(scope, step_id="11000", parameter="Thickness", dimension="chamber",
                period="2026-W51", unit="Sheet", groups=[hit, other])
    week = dict(item, dimension="week", period="", groups=[
        dict(hit, label="2026-W51", count=9, share=1, decision="insufficient", baseline=None)])
    data = dict(input_count=9, complete=True, series=[week, item],
                coverage=[dict(scope, status="ok", start="2026-12-14", end="2026-12-14",
                               matched_sheets=9, chamber_count=9)])
    target = tmp_path / "report"
    args = [arg for i in range(9) for arg in ("--sheet-id", f"{i:011}")]
    monkeypatch.setattr(sys, "argv", ["query.py", *args, "--output", str(target)])
    monkeypatch.setattr(cli, "request", lambda route, payload: data)
    assert cli.main() == 0
    summary = capsys.readouterr().out.strip()
    assert summary == ("查询覆盖完整。输入 9 片，共 2 项对比。集中 1 组，未见集中 1 组，证据不足 1 组。"
                       "集中性仅作排查线索。")
    source = target / "concentration.json"
    assert {p.name for p in target.iterdir()} == {"report.html", "concentration.json"}
    report = (target / "report.html").read_text(encoding="utf-8")
    assert report.startswith("<!doctype html>")
    assert summary in report and report.index("查询覆盖范围") < report.index("集中组速查") < report.index("<svg")
    assert 'href="#s0"' in report and report.count("<svg") == 2 and "关联 9 片" in report
    saved = json.loads(source.read_text(encoding="utf-8"))
    saved["series"].reverse()
    next(s for s in saved["series"] if s["dimension"] == "chamber")["groups"].reverse()
    assert cli.render_report(saved) == report
    script = Path(cli.__file__).with_name("draw_report.py")
    redrawn = tmp_path / "again.html"
    run = subprocess.run([sys.executable, "-X", "utf8", "-S", str(script), str(source), str(redrawn)],
                         capture_output=True, encoding="utf-8", check=True, cwd=tmp_path, timeout=15)
    assert run.stdout.strip() == summary
    assert redrawn.read_bytes() == (target / "report.html").read_bytes()


def test_offline_partial_preserves_warning_and_rejects_inconsistent_data(cli, tmp_path):
    data = dict(input_count=3, complete=False, series=[], coverage=[
        dict(product="P", module="AOI_RS", factory="TP", status="unavailable",
             start=None, end=None, matched_sheets=0)])
    source = tmp_path / "input.json"
    script = Path(cli.__file__).with_name("draw_report.py")

    def redraw(name):
        source.write_text(json.dumps(data), encoding="utf-8")
        return subprocess.run([sys.executable, "-X", "utf8", "-S", str(script), str(source), name],
                              capture_output=True, encoding="utf-8", cwd=tmp_path, timeout=15)

    for name in ("partial.md", "partial.MD", "partial.markdown", "partial.pdf"):
        refused = redraw(name)
        assert refused.returncode == 1 and ".html" in refused.stderr
        assert not refused.stdout and not (tmp_path / name).exists()
    run = redraw("partial.html")
    partial = (tmp_path / "partial.html").read_text(encoding="utf-8")
    assert run.returncode == 0 and "部分结果" in run.stdout and run.stdout.strip() in partial
    assert "暂不可用" in partial and "未见集中" not in partial
    assert redraw("partial.html").returncode == 1
    assert (tmp_path / "partial.html").read_text(encoding="utf-8") == partial
    data["complete"] = True
    invalid = redraw("invalid.html")
    assert invalid.returncode == 1 and not invalid.stdout and "未能生成报告" in invalid.stderr
    assert not (tmp_path / "invalid.html").exists()
