import pandas as pd

from src.indicator_domain.infrastructure.qtime.decoration_repository import (
    QTimeDecorationRepository,
)


def test_qtime_decoration_repository_reads_the_legacy_ledger_without_writing(tmp_path) -> None:
    repository = QTimeDecorationRepository(tmp_path / "qtime_oos_decoration.xlsx")
    decisions = pd.DataFrame(
        [
            {
                "prodcode": "M626",
                "step_desc": "Half Cutting->EVA&TFE",
                "lot_id": "L001",
                "timekey": "20260902010000",
                "flag": False,
            }
        ]
    )

    decisions.to_excel(repository.decoration_path, sheet_name="决策台账", index=False)
    before = repository.decoration_path.read_bytes()

    result = repository.load_decisions()
    assert result.to_dict("records") == decisions.to_dict("records")
    assert repository.decoration_path.read_bytes() == before
