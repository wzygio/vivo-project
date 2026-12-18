"""Compose published history and concentration reads, plus offline trace producers."""

from datetime import date, timedelta
from functools import partial

from src.shared_kernel.infrastructure.api_workbook_cache import BoundedWorkbookCache
from src.shared_kernel.infrastructure.public_visibility import (
    CAPABILITY_DISPLAY_NAMES,
    DISPLAY_NAMES,
    hidden_row,
    read_switches,
)


def concentration_store():
    from src.quality_trace_domain.infrastructure.concentration.store import ConcentrationStore
    from src.shared_kernel.config import ConfigLoader

    return ConcentrationStore(ConfigLoader.get_project_root() / "data" / "quality_trace_domain" / "concentration")


def build_concentration(store=None, visible=None, *, lookup_sheets=None):
    from src.inline_domain.core.spc.calculator import calculate_cpk, calculate_cpm
    from src.quality_trace_domain.application.concentration.service import query
    from src.shared_kernel.config import ConfigLoader

    reader = BoundedWorkbookCache()
    storage = store if store is not None else concentration_store()

    def capability(*values):
        return calculate_cpk(*values), calculate_cpm(*values)

    def run(products, modules, factories, sheets, today, *, lots=()):
        switches = read_switches(reader) if visible is None else {}

        def public(product, module):
            labels = CAPABILITY_DISPLAY_NAMES.values() if module == "SPC" else [DISPLAY_NAMES[module]]
            return all(switches[name, product] is False for name in labels)

        lookup = lookup_sheets
        if lots and lookup is None:
            from src.yield_domain.composition import lookup_lot_sheets

            lookup = lookup_lot_sheets
        return query(products, modules, factories, sheets, today, lots=lots, lookup_sheets=lookup,
                     read=storage.read,
                     visible=visible or public, capability=capability,
                     sigma_source=ConfigLoader.get_spc_period_sigma_source() if "SPC" in modules else "")

    return run


def build_history(*, lookup_sheets=None):
    reader = BoundedWorkbookCache()

    def read_ids(ids, *, product, sections, factories, domains, today, **filters):
        from src.quality_trace_domain.application.history.service import query_history
        from src.quality_trace_domain.infrastructure.history.publications import (
            lookup,
            read_trend,
        )

        weekly = None
        sheets = tuple(s for s in ids["sheet"] if len(s) == 11)

        def trend(factor):
            nonlocal weekly
            domain, kind = factor.split("-")
            if domain == "SPC":
                name = CAPABILITY_DISPLAY_NAMES[kind]
            elif domain == "IQC":
                name = {"LIFETIME": "IQC 寿命规格预警", "MATERIAL": "IQC 蒸镀材料NG"}[kind]
            else:
                name = DISPLAY_NAMES[domain]
            if hidden_row(reader, name, product):
                return {"status": "no_match", "matches": []}
            if domain == "SPC":
                from src.inline_domain.application.spc.trace_members import (
                    WeeklyMembers,
                    capability_history,
                )
                from src.inline_domain.composition import (
                    build_capability_alert_query,
                    build_spc_sheet_membership_policy_signature,
                    build_spc_sheet_membership_store,
                )

                if weekly is None:
                    weekly = WeeklyMembers(
                        build_spc_sheet_membership_store(),
                        build_spc_sheet_membership_policy_signature(product),
                    )
                alerts = build_capability_alert_query(kind.lower(), workbook_reader=reader)
                return capability_history(
                    product, kind.lower(), sheets, factories, today, alerts, weekly.query
                )
            if domain == "IQC":
                from src.iqc_domain.composition import query_iqc

                return query_iqc(product, kind, sheets, reader)
            from src.inline_domain.composition import query_aoi

            return query_aoi(product, domain, sheets, factories, today, reader)

        return query_history(
            product,
            ids,
            sections,
            factories,
            domains,
            today,
            id_query=partial(lookup, reader=reader),
            trend_query=partial(read_trend, trend),
            **filters,
        )

    def read(product, ids, sections, factories, domains, today, *, expand_lots=False, **filters):
        query = partial(
            read_ids, product=product, sections=sections, factories=factories,
            domains=domains, today=today, **filters,
        )
        if not expand_lots:
            return query(ids)
        from src.quality_trace_domain.application.history.service import query_lot_history
        from src.yield_domain.composition import lookup_lot_sheets

        return query_lot_history(
            product, ids["lot"], lookup_sheets=lookup_sheets or lookup_lot_sheets, read_history=query
        )

    return read


def refresh_evaporation_batches(
    products: tuple[str, ...], end: date, *, start: date | None = None
) -> dict[str, int | None]:
    """Publish verified Glass links for both IQC factors outside the HTTP read path."""
    from src.iqc_domain.infrastructure.trace.index import index_path, publish_batches
    from src.quality_trace_domain.infrastructure.history.evaporation import load_batches
    from src.shared_kernel.infrastructure.db_handler import DatabaseManager

    start = start or end - timedelta(days=364)
    engine = DatabaseManager().engine
    if engine is None:
        raise RuntimeError("BATCH_SOURCE_UNAVAILABLE")
    mappings = load_batches(engine, products, start, end)
    if not mappings:
        raise ValueError("BATCH_WINDOW_EMPTY")
    counts = {}
    for product in products:
        mapping = mappings.get(product)
        counts[product] = publish_batches(index_path(product), product, mapping, start, end) if mapping else 0
    return counts
