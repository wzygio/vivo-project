"""Portable report generation and upstream selection safety."""
import importlib.util
from pathlib import Path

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


def test_direct_cli_handles_partial_empty_and_protects_prior_output(cli, tmp_path, monkeypatch):
    import sys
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
    assert "批次线索" in before and "覆盖不完整" in before
    assert cli.main() == 1 and (target / "report.html").read_text(encoding="utf-8") == before


def test_empty_yield_never_submits_an_empty_batch(cli, monkeypatch, tmp_path):
    import sys
    monkeypatch.setattr(sys, "argv", ["query.py", "--from-yield", "--output", str(tmp_path/"report")])
    def fetch(route, payload):
        assert route == "yield-traces"
        return {"meta": {"has_more":False, "next_cursor":None, "returned_count":0,
                         "period_start":"a", "period_end_exclusive":"b", "complete":True,
                         "failed_sources":[]}, "data":[]}
    monkeypatch.setattr(cli, "request", fetch)
    assert cli.main() == 0
