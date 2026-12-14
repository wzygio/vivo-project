"""Join only proven Glass-cycle links. Never infer an actual material lot from a part code."""

import json
from collections import defaultdict
from datetime import datetime
from hashlib import sha256


def cycle(value):
    text = str(value).strip()
    for pattern in ("%Y%m%d", "%Y/%m/%d", "%Y-%m-%d", "%y/%m/%d"):
        try:
            day = datetime.strptime(text, pattern).date()
            if 2000 <= day.year < 2100:
                return day.isoformat()
        except ValueError:
            continue
    raise ValueError("Unverified cycle")


def _text(row, name):
    value = row[name]
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Missing batch field")
    return value.strip()


def _stamp(value):
    return datetime.fromisoformat(str(value).strip()).isoformat()


def _inspection_key(row):
    # Dates and material numbers can be shared by different WMS inspections.
    parts = [_text(row, k) for k in ("inspection_id", "wms_lot")]
    return sha256(json.dumps(parts).encode()).hexdigest()


def _proof(link, batch):
    # Optional proof fields come from a separately verified inspection/load join.
    if not all(
        link.get(k)
        for k in (
            "consumed_lot",
            "wms_lot",
            "inspection_id",
            "inspection_time",
            "loaded_at",
            "request_date",
            "factory",
        )
    ):
        return None
    inspected, loaded = _stamp(link["inspection_time"]), _stamp(link["loaded_at"])
    if (
        _text(link, "consumed_lot") != _text(link, "wms_lot")
        or inspected > loaded
        or loaded[:10] != batch
        or _stamp(link["request_date"]) > inspected
    ):
        return None
    return [inspected, _stamp(link["request_date"]), _text(link, "factory"), _inspection_key(link)]


def build_index(product, glass_rows, material_rows):
    batches = defaultdict(set)
    materials = defaultdict(dict)
    for row in glass_rows:
        glass = _text(row, "glass_id")
        if row["product"] != product or len(glass) != 12 or glass[-1] not in "12":
            raise ValueError("Unexpected Glass scope")
        batches[glass].add(cycle(row["batch"]))
    for link in material_rows:
        if link["product"] != product:
            raise ValueError("Unexpected material scope")
        batch = cycle(link["batch"])
        proofs = materials[batch].setdefault(_text(link, "material"), [])
        proof = _proof(link, batch)
        if proof and proof not in proofs:
            proofs.append(proof)
    return {
        "schema": 1,
        "product": product,
        "glasses": {k: sorted(v) for k, v in batches.items()},
        "materials": dict(materials),
    }


def _lifetime(row, batches):
    batch = cycle(row["蒸镀批次"])
    if batch not in batches:
        return None
    value, limit = float(row["规格点数值"]), float(row["判定阈值"])
    if not value < limit:
        return None
    return {
        "period": batch,
        "source": "official",
        "glass_ids": batches[batch],
        "parameter": f"{row['测试画面']} / {row['指标']}",
        "evidence": [
            {
                "measure": f"{row['规格时间(H)']}h {row['取值方式']}",
                "value": value,
                "boundary": "lower",
                "limit": limit,
            }
        ],
    }


def _material(row, batches, materials):
    failed = [name for name in ("IQC结果", "COA结果") if row[name] == "NG"]
    if not failed:
        return None
    code = str(row["物料号"])
    inspected = _stamp(row["检验时间"])
    key = None
    if row.get("inspection_id") and row.get("wms_lot"):
        key = [inspected, _stamp(row["报检日期"]), str(row["工厂"]), _inspection_key(row)]
    hits = defaultdict(list)
    for batch, glasses in batches.items():
        proofs = materials.get(batch, {}).get(code)
        if proofs is None:
            continue
        source = "official" if key is not None and key in proofs else "clue"
        hits[source].extend(glasses)
    if not hits:
        return None
    return [
        {
            "source": source,
            "glass_ids": sorted(glasses),
            "occurred_at": inspected,
            "parameter": f"{code} / {row['特性项目']}",
            "evidence": [
                {"measure": line, "value": "NG", "boundary": "要求", "limit": "OK"} for line in failed
            ],
        }
        for source, glasses in hits.items()
    ]


def correlate(index, kind, sheets, rows):
    batches = defaultdict(list)
    missing = False
    for sheet in sheets:
        for tail in ("1", "2"):
            glass = sheet + tail
            options = index["glasses"].get(glass, [])
            if len(options) == 1:
                batches[options[0]].append(glass)
            else:
                missing = True
    events = []
    reason = "batch_unverified" if missing else ""
    if not batches:
        return {"status": "partial", "reason": "no_batch_evidence", "matches": []}
    if kind == "MATERIAL" and any(not index["materials"].get(b) for b in batches):
        reason = "material_unverified"
    proven = set()
    for row in rows:
        if index["product"] not in str(row["产品型号"]).split("、"):
            continue
        if kind == "LIFETIME":
            try:
                event = _lifetime(row, batches)
            except ValueError:
                reason = "batch_unverified"
                continue
            linked = [event] if event else []
        else:
            linked = _material(row, batches, index["materials"]) or []
        for event in linked:
            if event["source"] == "official":
                proven.update(event["glass_ids"])
            else:
                reason = "material_unverified"
            # Separate anonymous samples and inspection facts without publishing identities.
            fields = (
                ("蒸镀批次", "测试画面", "样品编号", "指标")
                if kind == "LIFETIME"
                else ("工厂", "物料号", "物料分类", "特性项目", "报检日期", "检验时间")
            )
            identity = [str(row[name]) for name in fields]
            if kind == "MATERIAL" and row.get("inspection_id") and row.get("wms_lot"):
                identity.append(_inspection_key(row))
            token = json.dumps(identity).encode()
            event["_key"] = sha256(token).hexdigest()
            event["factory"] = "OLED"
            event["matched_inputs"] = [
                {"type": "sheet", "id": s} for s in sorted({g[:11] for g in event["glass_ids"]})
            ]
            events.append(event)
    if not reason and any(set(glasses) - proven for glasses in batches.values()):
        reason = "source_incomplete"
    return {
        "status": "partial" if reason else "hit" if events else "no_match",
        "reason": reason,
        "matches": events,
    }
