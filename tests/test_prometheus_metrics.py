"""Tests for Prometheus /metrics export and worker instrumentation."""

from fastapi.testclient import TestClient

from backend.app.api import routes
from backend.app.main import app
from backend.app.storage.repository import EventRepository


client = TestClient(app)


def test_prometheus_metrics_endpoint_exposes_streamforge_series(
    tmp_path, monkeypatch
):
    test_repository = EventRepository(tmp_path / "metrics_test.db")
    monkeypatch.setattr(routes, "repository", test_repository)

    client.post(
        "/api/v1/events",
        json={
            "event_id": "prom-evt-001",
            "truck_id": "TRK-PROM-1",
            "temperature": 4.2,
            "timestamp": "2026-10-16T12:00:00Z",
        },
    )
    client.post("/api/v1/worker/process?limit=10")

    response = client.get("/metrics")
    assert response.status_code == 200
    assert "text/plain" in response.headers["content-type"]

    body = response.text
    assert "streamforge_events_ingested_total" in body
    assert "streamforge_events_processed_total" in body
    assert "streamforge_consumer_lag" in body
    assert "streamforge_processing_latency_seconds" in body
