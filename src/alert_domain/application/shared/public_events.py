"""Read-only event projection for authorized consumers, including the weekly mail feed."""
from __future__ import annotations

from collections.abc import Callable
from datetime import date

from src.alert_domain.application.shared.ports import EventMetadata, PublicEventSource
from src.alert_domain.core.shared.events import (
    PublicEventFilter, ResultUnavailable, event_identity, normalize_sheet_ids, released_rows,
)
from src.shared_kernel.core.station import station_section


class PublicEventQuery:
    def __init__(
        self, *, source_reader: PublicEventSource, hidden: Callable[[str, str], bool],
        metadata: EventMetadata, capability_hidden: Callable[[str, str], bool] | None = None,
        sheet_membership: Callable[[PublicEventFilter, dict], list[str] | None] | None = None,
    ) -> None:
        self._source_reader = source_reader
        self._hidden = hidden
        self._metadata = metadata
        self._capability_hidden = capability_hidden
        self._sheet_membership = sheet_membership

    def read(self, query: PublicEventFilter, factories: tuple[str, ...], reference_date: date) -> list[dict]:
        if query.product is None or query.sub_domain is None or query.event_type is None:
            raise ResultUnavailable('Source query must be resolved')
        # Deliberately precedes source access: hidden state cannot leak through
        # source failures, publication dates, counts, or pagination versions.
        capability = query.event_type in ('CPK', 'CPM')
        if capability:
            if self._capability_hidden is None:
                raise ResultUnavailable('Capability public policy unavailable')
            hidden = self._capability_hidden(query.event_type, query.product)
        else:
            hidden = self._hidden(query.sub_domain, query.product)
        if hidden:
            return []
        result = self._source_reader(query, reference_date, factories)
        public: list[dict] = []
        for row in released_rows(result):
            normalized = event_identity(query, row)
            # Filter known factory scope before enrichment; invalid inaccessible
            # station metadata must not change an authorized caller's result.
            if normalized['factory'] and normalized['factory'] not in factories:
                continue
            if query.entity_type and query.entity_type != normalized['entity_type']:
                continue
            if not capability and query.entity_id and query.entity_id != normalized['entity_id']:
                continue
            if query.step_id and query.step_id != normalized['step_id']:
                continue
            if query.parameter_name and query.parameter_name != normalized['parameter_name']:
                continue
            if query.sub_domain == 'Yield':
                enriched = {'factory': normalized['factory'], 'step_id': None, 'layer': None}
            else:
                enriched = self._metadata.enrich(
                    query.sub_domain, query.product, normalized['entity_id'], normalized['parameter_name'],
                    normalized['factory'], normalized['step_id'],
                )
            if enriched['factory'] not in factories:
                continue
            if query.layer and query.layer != enriched['layer']:
                continue
            if capability:
                members = self._sheet_membership(query, row) if self._sheet_membership is not None else None
                try:
                    members = normalize_sheet_ids(members) if members is not None else None
                except ValueError:
                    members = None
                if query.entity_id and (members is None or query.entity_id not in members):
                    continue
                normalized = {**normalized, 'entity_id': members}
            public.append({
                **normalized,
                "sub_domain": query.sub_domain, "product": query.product, "event_type": query.event_type,
                "factory": enriched["factory"], "step_id": enriched["step_id"], "layer": enriched["layer"],
                "section": station_section(enriched["step_id"]),
            })
        return public
