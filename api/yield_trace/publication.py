"""Offline Sheet index produced by inspection or explicit maintenance."""
from __future__ import annotations

import json
from pathlib import Path

from src.shared_kernel.config import ConfigLoader
from src.shared_kernel.infrastructure.file_lock import publication_lock
from src.shared_kernel.snapshot_paths import snapshot_component, snapshot_directory


def index_path(product: str) -> Path:
    folder = snapshot_directory(ConfigLoader.get_project_root() / 'data', 'yield_domain', 'sheet_lot')
    return folder / f'trace_{snapshot_component(product)}.json'


def read_index(product: str, metadata: dict) -> dict:
    path = index_path(product)
    if path.stat().st_size > 64 * 1024 * 1024:
        raise ValueError('Sheet index too large')
    data = json.loads(path.read_text(encoding='utf-8'))
    if (data['version'] != 1 or data['product'] != product
            or data['lot_scope'] != metadata.get('lot_scope')
            or data['source_refreshed_at'] != metadata['source_refreshed_at']
            or not isinstance(data['lots'], dict)):
        raise ValueError('Sheet publication mismatch')
    return data['lots']


def publish_sheets(analysis, config, product_dir, context, signature, health, *, manager=None) -> int:
    from api.inspection.application import atomic_report
    from src.yield_domain.application.sheet_lot.trace_index import build_trace_index

    product = config.data_source.product_code
    path = index_path(product)
    if health['status'] != 'fresh' or not health['refreshed_at']:
        raise ValueError('Trace needs complete report inputs')
    with publication_lock(path):
        sheet = analysis.get_sheet_defect_rates(
            config, product_dir, _db_manager=manager, read_only=True, snapshot_signature=signature, **context)
        if sheet is None:
            raise ValueError('No Sheet report available')
        lots = build_trace_index(sheet)
        scope = config.data_source.lot_ids
        atomic_report(path, {
            'version': 1, 'product': product, 'source_refreshed_at': health['refreshed_at'],
            'lot_scope': ','.join(sorted(set(scope))) if scope is not None else None,
            'lots': lots,
        })
        return len(lots)
