"""Publish a fresh daily generation after reconciling the visibility register."""
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import date

from src.alert_domain.application.matrix.ports import MatrixSnapshot
from src.alert_domain.core.shared.results import CELL_STATE_ERROR


@dataclass(frozen=True)
class MatrixPublication:
    counts: dict[str, int]
    failed_cells: tuple[str, ...]


def publish_matrix_snapshot(
    *, query: Callable[..., dict], snapshot: MatrixSnapshot, reference_date: date,
    products: Sequence[str] | None = None,
    sync_decisions: Callable[[Iterable[str], Sequence[str]], None] | None = None,
) -> MatrixPublication:
    """Never republish an earlier snapshot or replace it on an empty/failed run."""
    options = {} if products is None else {"products": tuple(products)}
    payload = query(reference_date=reference_date, reuse_snapshot=False, **options)
    cells = payload.get("cells")
    if not cells:
        raise ValueError("Empty alert matrix")
    result = MatrixPublication(
        counts=dict(Counter(cell["state"] for cell in cells.values())),
        failed_cells=tuple(
            f"{row}|{product}" for (row, product), cell in cells.items()
            if cell["state"] == CELL_STATE_ERROR
        ),
    )
    if sync_decisions is not None:
        sync_decisions((row["display_name"] for row in payload["rows"]), payload["products"])
    snapshot.write(payload)
    return result
