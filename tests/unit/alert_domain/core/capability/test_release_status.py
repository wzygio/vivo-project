"""Capability rollups consume the producer's normalized decision."""
import pandas as pd
import pytest

from src.alert_domain.core.capability.latest import released_capability_mask


@pytest.mark.parametrize("metric", ["cpk", "cpm"])
def test_only_released_warnings_survive(metric):
    rows = pd.DataFrame({
        "flag": [False, True, "Delete", False, "False", None],
        "status": ["预警", "预警", "预警", "达标", "预警", "预警"],
    })
    assert released_capability_mask(rows, metric).tolist() == [True, False, False, False, True, False]
    with pytest.raises(ValueError, match="decision status"):
        released_capability_mask(rows.drop(columns="status"), metric)
