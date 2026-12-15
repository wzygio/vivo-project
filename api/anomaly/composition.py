"""Bind the authenticated anomaly endpoint to the read-only alert projection."""
from api.anomaly.service import PublishedAnomalyService
from src.alert_domain.composition import build_public_event_query


def build_service() -> PublishedAnomalyService:
    return PublishedAnomalyService(build_public_event_query())
