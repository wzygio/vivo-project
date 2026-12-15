"""Offline read of the same partitioned business window as Yield panel details."""

from datetime import date, timedelta

from sqlalchemy import bindparam, text

from src.quality_trace_domain.core.history.evaporation import resolve_batches

_MAX_ROWS = 500_000
_BATCH_ROWS = (
    text("""
    SELECT productcode, glass_id, lot, timekey
    FROM mdw.spot_glass_batch_info
    WHERE productcode IN :products
      AND timekey >= :start AND timekey < :stop
    LIMIT :row_limit
""")
    .bindparams(bindparam("products", expanding=True), row_limit=_MAX_ROWS + 1)
    .execution_options(yield_per=4096)
)


def load_batches(engine, products: tuple[str, ...], start: date, end: date):
    if not products or start > end or any(not p for p in products):
        raise ValueError("Invalid batch scope")
    params = {
        "products": products,
        "start": start.strftime("%Y%m%d"),
        "stop": (end + timedelta(days=1)).strftime("%Y%m%d"),
    }

    def bounded(rows):
        for count, row in enumerate(rows, 1):
            if count > _MAX_ROWS:
                raise ValueError("Batch window too large")
            yield row

    with engine.connect() as connection:
        connection.execute(text("SET TRANSACTION READ ONLY"))
        connection.execute(text("SET LOCAL statement_timeout = '30s'"))
        return resolve_batches(bounded(connection.execute(_BATCH_ROWS, params)))
