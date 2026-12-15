"""One sorted, atomically replaced Parquet per report scope, including empty scopes."""
from bisect import bisect_left
from datetime import date
import json
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import sleep

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from src.shared_kernel.snapshot_paths import snapshot_component

FORMAT = "selection-v2"
ROW_GROUP_SIZE = 8192


def matching_groups(pf: pq.ParquetFile, keys: list[str]) -> list[int]:
    """Large Arrow IN predicates can skip pruning. Check sorted bounds explicitly."""
    column = pf.schema_arrow.get_field_index("lookup")
    groups = []
    for i in range(pf.num_row_groups):
        stats = pf.metadata.row_group(i).column(column).statistics
        if stats is None or not stats.has_min_max:
            groups.append(i)
            continue
        pos = bisect_left(keys, stats.min)
        if pos < len(keys) and keys[pos] <= stats.max:
            groups.append(i)
    return groups


class ConcentrationStore:
    def __init__(self, root: Path):
        self.root = root

    def _path(self, product: str, module: str, factory: str) -> Path:
        return (self.root / snapshot_component(product) / snapshot_component(module)
                / (snapshot_component(factory) + ".parquet"))

    def publish(self, product: str, module: str, factory: str, start: date, end: date,
                facts: pd.DataFrame) -> None:
        path = self._path(product, module, factory)
        path.parent.mkdir(parents=True, exist_ok=True)
        if start > end or (not facts.empty and not facts["day"].between(str(start), str(end)).all()):
            raise ValueError("Invalid concentration window")
        ordered = facts.sort_values("lookup", kind="stable")
        ordered.attrs = {}
        table = pa.Table.from_pandas(ordered, preserve_index=False).replace_schema_metadata({
            "format": FORMAT, "product": product, "module": module, "factory": factory,
            "start": str(start), "end": str(end),
            "codes": json.dumps(facts.attrs.get("codes", []), ensure_ascii=True),
        })
        with NamedTemporaryFile(dir=path.parent, delete=False) as file:
            tmp = Path(file.name)
        try:
            pq.write_table(table, tmp, compression="zstd", row_group_size=ROW_GROUP_SIZE)
            # A Windows reader can hold the previous generation open very briefly.
            for delay in (0.05, 0.15, 0.4, 0.8, None):
                try:
                    tmp.replace(path)
                    break
                except PermissionError as exc:
                    if delay is None or getattr(exc, "winerror", None) not in (5, 32):
                        raise
                    sleep(delay)
        finally:
            tmp.unlink(missing_ok=True)

    def read(self, product: str, module: str, factory: str, sheets: tuple[str, ...]
             ) -> tuple[pd.DataFrame, date, date]:
        path = self._path(product, module, factory)
        keys = sorted({s[:9] if module == "Q-Time" else s for s in sheets})
        # Keep the metadata and rows on the same generation even during replacement.
        with path.open("rb") as source:
            pf = pq.ParquetFile(source)
            meta = pf.schema_arrow.metadata or {}
            for field, expected in (("format", FORMAT), ("product", product),
                                    ("module", module), ("factory", factory)):
                if meta.get(field.encode()) != expected.encode():
                    raise ValueError("Wrong concentration scope")
            start, end = (date.fromisoformat(meta[name].decode()) for name in (b"start", b"end"))
            if start > end or not {"lookup", "carrier", "day", "step", "parameter", "value"} <= set(pf.schema_arrow.names):
                raise ValueError("Invalid concentration publication")
            if not pf.metadata.num_rows:
                return pd.DataFrame(), start, end
            groups = matching_groups(pf, keys)
            if not groups:
                return pd.DataFrame(), start, end
            selected = pa.array(keys, type=pf.schema_arrow.field("lookup").type)
            batches = []
            for batch in pf.iter_batches(row_groups=groups, batch_size=ROW_GROUP_SIZE, use_threads=False):
                mask = pc.is_in(batch.column("lookup"), value_set=selected)
                batches.append(batch.filter(mask))
            frame = pa.Table.from_batches(batches).to_pandas()
            if module == "AOI_RS":
                frame.attrs["codes"] = json.loads(meta[b"codes"])
        if not frame["day"].between(str(start), str(end)).all():
            raise ValueError("Invalid concentration dates")
        return frame, start, end
