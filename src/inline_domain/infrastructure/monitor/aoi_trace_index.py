"""Atomic, independently rebuildable AOI day indices. No ledger writes."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from uuid import uuid4

from src.inline_domain.core.shared.aoi_trace import SCHEMA
from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.snapshot_paths import snapshot_component


def trace_directory() -> Path:
    return ConfigLoader.get_project_root() / "data" / "inline_domain" / "monitor" / "aoi_membership"


def digest(payload: dict) -> str:
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True, allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def day_path(root: Path, source: str, scope: str, product: str, day: str) -> Path:
    if source not in ("official", "replay") or scope not in ("aoi_tt", "aoi_rs"):
        raise ValueError("Invalid AOI membership location")
    return root / source / scope / snapshot_component(product) / f"{snapshot_component(day)}.json"


def save_day(root: Path, source: str, payload: dict) -> str:
    path = day_path(root, source, payload["scope"], payload["product"], payload["target_date"])
    token = digest(payload)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(f".{uuid4().hex}.tmp")
    try:
        temporary.write_text(json.dumps({"payload": payload, "sha256": token},
                                       separators=(",", ":"), allow_nan=False), encoding="utf-8")
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
    return token


def load_day(root: Path, source: str, scope: str, product: str, day: str,
             policy: str, token: str | None = None) -> dict:
    path = day_path(root, source, scope, product, day)
    if path.stat().st_size > 16 * 1024 * 1024:
        raise ValueError("AOI membership index exceeds daily limit")
    content = json.loads(path.read_text(encoding="utf-8"))
    data = content["payload"]
    if (data["product"] != product or data["scope"] != scope or data["target_date"] != day
            or data["schema"] != SCHEMA or data["policy"] != policy or not data["source_version"]
            or digest(data) != content["sha256"] or (token is not None and token != content["sha256"])
            or not 0 <= len(data["events"]) <= data["evaluable_count"] <= data["evaluation_count"]):
        raise ValueError("Invalid AOI membership generation")
    return data
