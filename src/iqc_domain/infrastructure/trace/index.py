"""Atomic offline index. The HTTP reader cannot build or modify it."""

import json
import os
import tempfile
from pathlib import Path

from src.iqc_domain.core.trace.evidence import build_index
from src.iqc_domain.infrastructure.eva_materials.alert_workbook import (
    EVAPORATION_DECISIONS,
)
from src.iqc_domain.infrastructure.lifetime.publication import read_lifetime_publication
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.snapshot_paths import snapshot_component

MAX_BYTES = 32 * 1024 * 1024


def index_path(product):
    return (
        ConfigLoader.get_project_root()
        / "data"
        / "iqc_domain"
        / "trace"
        / (snapshot_component(product) + ".json")
    )


def publish(path: Path, product, glasses, materials):
    index = build_index(product, glasses, materials)
    return _save(path, index)


def publish_batches(path: Path, product, mapping, start, end):
    """Only replace an automatic index. A maintained CSV release owns its product."""
    glasses = ({"product": product, "glass_id": glass, "batch": batch} for glass, batch in mapping.items())
    index = build_index(product, glasses, ())
    index.update(source="spot_glass_batch_info", start=start.isoformat(), end=end.isoformat())
    return _save(path, index)


def _save(path, index):
    raw = json.dumps(index, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    if not index["glasses"] or len(raw) > MAX_BYTES:
        raise ValueError("Invalid index size")
    path.parent.mkdir(parents=True, exist_ok=True)
    with publication_lock(path):
        if index.get("source") and path.exists():
            current = read_index(path, index["product"])
            if current.get("source") != index["source"] or current["materials"]:
                return None
            if current["end"] > index["end"]:
                raise ValueError("Cannot replace a newer Glass publication")
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            tmp = Path(stream.name)
        try:
            tmp.write_bytes(raw)
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
    return len(index["glasses"])


def read_index(path, product):
    with path.open("rb") as stream:
        payload = stream.read(MAX_BYTES + 1)
    if len(payload) > MAX_BYTES:
        raise ValueError("Oversize index")
    data = json.loads(payload)
    if (
        not isinstance(data, dict)
        or data.get("schema") != 1
        or data.get("product") != product
        or not isinstance(data.get("glasses"), dict)
        or not isinstance(data.get("materials"), dict)
    ):
        raise ValueError("Index unavailable")
    return data


def public_alerts(product, kind, reader):
    key = "lifetime_alerts" if kind == "LIFETIME" else "evaporation_alerts"
    path = ConfigLoader.get_domain_resource_path("iqc_domain", key)
    stat = path.stat()
    sheets = reader(str(path.resolve()), stat.st_mtime_ns, stat.st_size)
    meta = sheets["__meta__"]
    if len(meta) != 1 or meta.iloc[0]["status"] != "success":
        raise ValueError("Invalid IQC publication")
    row = meta.iloc[0]
    if product not in str(row["products"]).split("、"):
        raise ValueError("Product missing from IQC scope")
    if kind == "LIFETIME":
        frame = read_lifetime_publication(sheets["寿命预警"], row, allow_decision_edits=True)
        windows = []
    else:
        frame = EVAPORATION_DECISIONS.read(sheets, row)
        windows = [[str(row["start_date"]), str(row["end_date"])]]
    return frame.to_dict("records"), windows
