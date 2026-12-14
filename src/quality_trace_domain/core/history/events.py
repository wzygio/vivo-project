"""Public event identity and counts are independent of upstream ID sources."""

import json
from collections import Counter
from hashlib import sha256


def signature(data: object) -> str:
    payload = json.dumps(data, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))
    return sha256(payload.encode()).hexdigest()


def counts(rows: list[dict]) -> dict:
    sources = Counter(row["source"] for row in rows)
    matched = {
        (ref["type"], ref["id"]) for row in rows if row["source"] != "clue" for ref in row["matched_inputs"]
    }
    return {
        "event_count": len(rows),
        "matched_count": len(matched),
        "official": sources["official"],
        "replay": sources["replay"],
        "clue": sources["clue"],
    }


def summarize(rows, coverage, sections, input_count):
    overall = counts(rows)
    return {
        "input_count": input_count,
        "event_count": overall["event_count"],
        "matched_count": overall["matched_count"],
        "by_section": {name: counts([row for row in rows if row["section"] == name]) for name in sections},
        "by_factor": {
            name: counts([row for row in rows if row["factor"] == name])
            for name in dict.fromkeys(item["factor"] for item in coverage)
        },
    }


def public_event(product: str, section: str, factor: str, row: dict) -> dict:
    event = dict(row, product=product, section=section, factor=factor)
    event.setdefault("source", "official")
    if section == "id_history":
        event["matched_inputs"] = [
            {"type": row["entity_type"], "id": value} for value in event.pop("matched_ids")
        ]
    # A new subset of input IDs must still reference the same business event.
    identity = {k: v for k, v in event.items() if k not in ("matched_inputs", "glass_ids")}
    event.pop("_key", None)
    return dict(event, event_id=signature(identity)[:24])
