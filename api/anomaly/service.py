"""Validate and serialize the public event projection at the HTTP boundary."""
from __future__ import annotations

from datetime import date

from api.anomaly.schemas import AnomalyQuery, AnomalyRecord, CapabilityRecord, public_record_sort_key
from src.alert_domain.application.shared.public_events import PublicEventQuery
from src.alert_domain.core.shared.events import PublicEventFilter, ResultUnavailable


class PublishedAnomalyService:
    def __init__(self, projection: PublicEventQuery | None = None, **readers) -> None:
        if projection is not None and readers:
            raise TypeError("Supply a projection or individual readers")
        self._projection = projection if projection is not None else PublicEventQuery(**readers)

    def read(self, query: AnomalyQuery, factories: tuple[str, ...], reference_date: date) -> list[dict]:
        if query.product is None or query.sub_domain is None or query.event_type is None:
            raise ResultUnavailable("Source query must be resolved")
        selection = PublicEventFilter(
            product=query.product, sub_domain=query.sub_domain, event_type=query.event_type,
            start_date=query.start_date, end_date=query.end_date, entity_type=query.entity_type,
            entity_id=query.entity_id, step_id=query.step_id, parameter_name=query.parameter_name,
            layer=query.layer,
        )
        rows = self._projection.read(selection, factories, reference_date)
        model = CapabilityRecord if query.event_type in ("CPK", "CPM") else AnomalyRecord
        public = [model(**row).model_dump(mode="json", by_alias=True) for row in rows]
        public.sort(key=public_record_sort_key, reverse=True)
        return public
