"""Use Yield's latest Sheet batch while retaining only observed Glass members."""

from collections import defaultdict
from collections.abc import Iterable

Row = tuple[str, str, str | None, str]


def resolve_batches(rows: Iterable[Row]) -> dict[str, dict[str, str]]:
    """Rank by timekey then full lot (null last) before reducing lot to its date key."""
    latest = {}
    for product, glass, lot, timekey in rows:
        if not product or not timekey or not glass or len(glass) != 12 or glass[-1] not in "12":
            raise ValueError("Invalid evaporation identity")
        halves = latest.setdefault((product, glass[:11]), {})
        rank = (timekey, lot is not None, lot or "")
        if glass not in halves or rank > halves[glass]:
            halves[glass] = rank

    result = defaultdict(dict)
    for (product, _sheet), halves in latest.items():
        batch_no = max(halves.values())[2][:8]
        if not batch_no:
            continue
        for glass, (_, _, lot) in halves.items():
            if lot[:8] == batch_no:
                result[product][glass] = batch_no
    return dict(result)
