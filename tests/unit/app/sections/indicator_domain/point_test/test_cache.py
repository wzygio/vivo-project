"""Native cache identity covers changed files and independent configured paths."""

from types import SimpleNamespace

from app.sections.indicator_domain.point_test.dashboard import fetch_report_payload


def test_full_path_version_and_manual_refresh_invalidate_cache(monkeypatch):
    calls = []

    def build(path, *, work_order_types):
        def read():
            calls.append((str(path), work_order_types))
            return {"value": len(calls)}
        return SimpleNamespace(read_report=read)

    monkeypatch.setattr("app.sections.indicator_domain.point_test.dashboard.build_point_test_service", build)
    fetch_report_payload.clear()
    try:
        assert fetch_report_payload("one.xlsx", (1, 100), ("P",)) == {"value": 1}
        assert fetch_report_payload("one.xlsx", (1, 100), ("P",)) == {"value": 1}
        assert fetch_report_payload("one.xlsx", (2, 100), ("P",)) == {"value": 2}
        assert fetch_report_payload("other.xlsx", (2, 100), ("P",)) == {"value": 3}
        assert fetch_report_payload("other.xlsx", (2, 101), ("P",)) == {"value": 4}
        assert fetch_report_payload("other.xlsx", (2, 101), ("ESLC", "P")) == {"value": 5}
        assert calls[-1] == ("other.xlsx", ("ESLC", "P"))
        fetch_report_payload.clear()
        assert fetch_report_payload("other.xlsx", (2, 101), ("ESLC", "P")) == {"value": 6}
    finally:
        fetch_report_payload.clear()
