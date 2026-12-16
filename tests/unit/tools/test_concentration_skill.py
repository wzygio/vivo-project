"""Portable report generation and upstream selection safety."""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys

import pytest


@pytest.fixture
def cli(monkeypatch):
    root = Path(__file__).resolve().parents[3] / "skills/trace-concentration/scripts"
    monkeypatch.syspath_prepend(str(root))
    spec = importlib.util.spec_from_file_location("concentration_cli", root / "query.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    return script


def test_yield_deduplicates_by_product_and_carries_partial_pages(cli):
    def request(route, payload):
        assert route == "yield-traces"
        more = not payload.get("cursor")
        return {"meta": {"has_more": more, "next_cursor": "next" if more else None,
                         "complete": more, "period_start":"a", "period_end_exclusive":"b",
                         "failed_sources": [], "returned_count": 1},
                "data": [{"product":"Z517", "lots":[{"sheet_ids":["00000000001", "00000000002"]}]}]}

    ids, complete = cli.from_yield(request, {})
    assert ids == {"Z517":["00000000001", "00000000002"]}
    assert not complete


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
    assert summary in (tmp_path / "report/report.html").read_text(encoding="utf-8")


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
    report = (target / "report.html").read_text(encoding="utf-8")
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
