"""Assemble only published, read-only domain adapters, lazily per requested factor."""

from functools import partial

from src.shared_kernel.infrastructure.api_workbook_cache import BoundedWorkbookCache
from src.shared_kernel.infrastructure.public_visibility import (
    CAPABILITY_DISPLAY_NAMES,
    DISPLAY_NAMES,
    hidden_row,
)


def build_history():
    reader = BoundedWorkbookCache()

    def read(product, ids, sections, factories, domains, today, **filters):
        from src.quality_trace_domain.application.history.id_history import lookup
        from src.quality_trace_domain.application.history.service import query_history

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
            trend_query=trend,
            **filters,
        )

    return read
