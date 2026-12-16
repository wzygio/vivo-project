"""Public event visibility, identity and provenance independent of FastAPI."""
from datetime import date

import pandas as pd
import pytest

from src.alert_domain.application.shared.public_events import PublicEventQuery
from src.alert_domain.core.shared.events import PublicEventFilter, ResultUnavailable


DAY = date(2026, 12, 15)
QUERY = PublicEventFilter("P1", "SPC", "OOS")


def forbidden(*args):
    pytest.fail("An inaccessible result must not be opened")


def test_hidden_policy_is_resolved_before_opening_any_result():
    query = PublicEventQuery(source_reader=forbidden, hidden=lambda *_: True, metadata=None,
                             capability_hidden=lambda *_: True)
    assert query.read(QUERY, ("ARRAY",), DAY) == []
    assert query.read(PublicEventFilter("P1", "SPC", "CPK"), ("ARRAY",), DAY) == []


def test_missing_release_evidence_cannot_become_a_green_display_default():
    query = PublicEventQuery(source_reader=lambda *_: {"state": "no_data", "records": pd.DataFrame()},
                             hidden=lambda *_: False, metadata=None)
    with pytest.raises(ResultUnavailable):
        query.read(QUERY, ("ARRAY",), DAY)


def test_station_enrichment_cannot_replace_authorized_identity_or_add_columns():
    class Metadata:
        @staticmethod
        def enrich(*args):
            return {"factory": "ARRAY", "step_id": "100", "layer": "L1", "product": "P2",
                    "entity_id": "other", "event_type": "OOC", "internal": "private"}

    rows = pd.DataFrame([
        {"flag": flag, "sheet_id": sheet, "sheet_start_time": "2026-12-11 09:00",
         "param_name": "CD", "factory": factory, "step_id": "100", "oos_type": "USL"}
        for flag, sheet, factory in [(False, "001", "ARRAY"), (True, "002", "ARRAY"),
                                     (False, "003", "OLED"), ("Delete", "004", "ARRAY")]
    ])
    query = PublicEventQuery(source_reader=lambda *_: {"state": "ok", "records": rows},
                             hidden=lambda *_: False, metadata=Metadata())
    record, = query.read(QUERY, ("ARRAY",), DAY)
    assert (record["product"], record["entity_id"], record["event_type"]) == ("P1", "001", "OOS")
    assert record["layer"] == "L1"
    assert "internal" not in record and "flag" not in record
