"""Lot expansion uses observed Panel identities before any defect selection."""

from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.quality_trace_domain.application.history.service import query_lot_history
from src.yield_domain.infrastructure.repositories.yield_repository import read_lot_sheets


def test_panel_pairs_are_product_scoped_exact_and_independent_of_defects(tmp_path):
    path = tmp_path / "panels.parquet"
    lot = "L3Z66A006"
    pq.write_table(pa.table({
        "prod_code": ["Z517"] * 3 + ["M678", "Z517", "Z517"],
        "lot_id": [lot] * 4 + ["L3Z66A007", lot],
        "sheet_id": [lot + suffix for suffix in ("02", "01", "02", "03")] + ["L3Z66A00701", lot + "04"],
        "warehousing_time": [datetime(2025, 1, 1)] * 5 + [datetime(2099, 1, 1)],
        "warehousing_event_time": [datetime(2025, 1, 1)] * 6,
    }), path, row_group_size=2)
    assert read_lot_sheets(path, "Z517", (lot,)) == {lot: [lot + "01", lot + "02"]}
    assert read_lot_sheets(path, "Z517", (lot + "01",)) == {}
    pq.write_table(pa.table({"warehousing_event_time": []}), path)
    assert read_lot_sheets(path, "Z517", (lot,)) == {}
    pq.write_table(pa.table({"sheet_id": [lot + "01"]}), path)
    with pytest.raises(ValueError):
        read_lot_sheets(path, "Z517", (lot,))


def test_unavailable_panel_snapshot_preserves_direct_lot_history():
    def missing(*args):
        raise FileNotFoundError

    def direct(ids):
        assert ids == {"lot": ("A",), "sheet": ()}
        return {"matches": [{"matched_inputs": [{"type": "lot", "id": "A"}]}],
                "coverage": [{"section": "trend_history", "status": "not_applicable"}]}

    data = query_lot_history("Z517", ("A",), lookup_sheets=missing, read_history=direct)
    assert data["lot_sheets"] is None
    assert data["coverage"][0]["reason"] == "lot_sheets_unavailable"
    assert data["matches"][0]["matched_inputs"] == [{"type": "lot", "id": "A"}]
