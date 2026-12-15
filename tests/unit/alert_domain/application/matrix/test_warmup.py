"""The scheduler and dashboard read the same published generation per cell."""
from datetime import date
import json
from types import SimpleNamespace

import pytest

from api.inspection import matrix_warmup
from src.alert_domain import composition
from src.alert_domain.application.matrix.alert_matrix_service import AlertMatrixContext
from src.alert_domain.application.matrix.warmup import publish_matrix_snapshot
from src.alert_domain.core.matrix.registry import MATRIX_ROWS
from src.alert_domain.core.shared.results import UNAVAILABLE
from src.alert_domain.infrastructure.matrix.alert_matrix_snapshot import DailyMatrixSnapshot
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure import indicator_cache


DAY = date(2026, 12, 15)
PRODUCTS = ("M626", "Z571")


class PublishedFacts:
    def __init__(self):
        self.reads = []
        self.versions = {}

    def signature(self, row, product, reference_date):
        assert reference_date == DAY
        return self.versions.get((row, product), "v1")

    def read(self, row, product, reference_date):
        assert reference_date == DAY
        self.reads.append((row, product))
        if row == "ctq_oos":
            return {"state": "no_data"}
        if (row, product) == ("spc_oos", "Z571"):
            return {"state": "alert", "alert_factories": ["ARRAY"]}
        return {"state": "ok"}


def test_scheduled_snapshot_and_interactive_query_share_published_generations(tmp_path, monkeypatch):
    facts = PublishedFacts()
    cutoff = SimpleNamespace(signature="cutoff-a")
    revisions = {}
    monkeypatch.setattr(composition, "build_published_alert_query", lambda: facts)
    monkeypatch.setattr(ConfigLoader, "get_report_cutoff_policy", lambda: cutoff)
    monkeypatch.setattr(ConfigLoader, "get_cache_ttl_seconds", lambda: 3600)
    monkeypatch.setattr(ConfigLoader, "get_default_decoration_flag", lambda policy: False)
    monkeypatch.setattr(indicator_cache, "get_indicator_product_revision",
                        lambda row, product: revisions.get((row, product), "0"))
    snapshot = DailyMatrixSnapshot(tmp_path / "daily.json")
    decisions = tmp_path / "matrix.xlsx"
    code = matrix_warmup.main([], store=snapshot, log_dir=tmp_path / "log",
                              reference_date=DAY, products=PRODUCTS, decision_path=decisions)
    assert code == 0
    assert decisions.is_file()
    expected = [(row.row_key, product) for row in MATRIX_ROWS for product in PRODUCTS]
    assert len(expected) == 28 and facts.reads == expected
    assert json.loads(snapshot.path.read_text(encoding="utf-8"))["report_cutoff"] == "cutoff-a"

    def interactive():
        return composition.query_alert_matrix(
            products=PRODUCTS, reference_date=DAY, snapshot=snapshot,
            context=AlertMatrixContext(DAY, facts.read),
            signature=lambda row, product: facts.signature(row, product, DAY),
        )

    facts.reads.clear()
    cells = interactive()["cells"]
    assert facts.reads == []
    assert cells["spc_oos", "Z571"]["alert_factories"] == ["ARRAY"]
    assert cells["ctq_oos", "M626"]["state"] == "no_data"
    revisions["spc_oos", "Z571"] = "1"
    facts.versions["qtime_sheet_oos", "M626"] = "v2"
    interactive()
    assert facts.reads == [("spc_oos", "Z571"), ("qtime_sheet_oos", "M626")]
    facts.reads.clear()
    cutoff.signature = "cutoff-b"
    interactive()
    assert facts.reads == expected


def test_bad_publication_or_signature_only_affects_one_cell_and_redacts_errors(caplog):
    def signature(row, product):
        if row == "spc_oos" and product == "Z571":
            raise OSError("private-source-name")
        return "fixture"

    def read(row, product, reference):
        if row == "ctq_oos" and product == "M626":
            raise ValueError("private-source-name")
        return {"state": "ok"}

    payload = composition.query_alert_matrix(
        products=PRODUCTS, context=AlertMatrixContext(DAY, read), reuse_snapshot=False,
        signature=signature, revision=lambda *_: "0",
    )
    failures = {key for key, cell in payload["cells"].items() if cell["state"] == "error"}
    assert failures == {("spc_oos", "Z571"), ("ctq_oos", "M626")}
    assert all(payload["cells"][key]["message"] == UNAVAILABLE for key in failures)
    assert "private-source-name" not in repr(payload) + caplog.text


@pytest.mark.parametrize("empty", [True, False])
def test_failed_preparation_keeps_previous_snapshot(tmp_path, empty):
    store = DailyMatrixSnapshot(tmp_path / "daily.json")
    store.path.write_bytes(b"previous")

    def prepare(names, products):
        assert tuple(names) == ("SPC",) and products == ["M626"]
        raise OSError("decision workbook locked")

    payload = {"products": ["M626"], "rows": [{"display_name": "SPC"}],
               "cells": {} if empty else {("spc_oos", "M626"): {"state": "ok"}}}
    with pytest.raises(ValueError if empty else OSError):
        publish_matrix_snapshot(query=lambda **_: payload, snapshot=store,
                                reference_date=DAY, sync_decisions=prepare)
    assert store.path.read_bytes() == b"previous"
