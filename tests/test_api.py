
import pytest
from fastapi.testclient import TestClient

from backend.app.main import app
from backend.app.api import routes
from backend.app.storage.repository import EventRepository


client = TestClient(app)


@pytest.fixture(autouse=True)
def reset_repository(tmp_path, monkeypatch):
    """Give each test an isolated SQLite database."""
    test_repository = EventRepository(tmp_path / "test_streamforge.db")
    monkeypatch.setattr(routes, "repository", test_repository)


def test_health_endpoint():
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "healthy"}


def test_submit_temperature_event():
    response = client.post(
        "/api/v1/events",
        json={
            "event_id": "event-001",
            "truck_id": "TRUCK-001",
            "temperature": 28.5,
            "timestamp": "2026-10-16T12:00:00Z",
        },
    )

    assert response.status_code == 200
    data = response.json()
    assert data["accepted"] is True
    assert data["average_temperature"] == 28.5
    assert data["reading_count"] == 1


def test_rolling_temperature_average():
    first = client.post(
        "/api/v1/events",
        json={
            "event_id": "event-101",
            "truck_id": "TRUCK-101",
            "temperature": 28.5,
            "timestamp": "2026-10-16T12:00:00Z",
        },
    )

    second = client.post(
        "/api/v1/events",
        json={
            "event_id": "event-102",
            "truck_id": "TRUCK-101",
            "temperature": 30.5,
            "timestamp": "2026-10-16T12:01:00Z",
        },
    )

    assert first.status_code == 200
    assert second.status_code == 200
    assert second.json()["average_temperature"] == 29.5
    assert second.json()["reading_count"] == 2


def test_duplicate_event_is_rejected():
    event = {
        "event_id": "event-duplicate",
        "truck_id": "TRUCK-201",
        "temperature": 29.0,
        "timestamp": "2026-10-16T12:00:00Z",
    }

    first = client.post("/api/v1/events", json=event)
    second = client.post("/api/v1/events", json=event)

    assert first.json()["accepted"] is True
    assert second.json()["accepted"] is False
    assert second.json()["reason"] == "duplicate_event"


def test_different_trucks_are_processed_independently():
    client.post(
        "/api/v1/events",
        json={
            "event_id": "event-truck-a",
            "truck_id": "TRUCK-A",
            "temperature": 20.0,
            "timestamp": "2026-10-16T12:00:00Z",
        },
    )

    response = client.post(
        "/api/v1/events",
        json={
            "event_id": "event-truck-b",
            "truck_id": "TRUCK-B",
            "temperature": 40.0,
            "timestamp": "2026-10-16T12:00:00Z",
        },
    )

    assert response.status_code == 200
    assert response.json()["truck_id"] == "TRUCK-B"
    assert response.json()["average_temperature"] == 40.0
    assert response.json()["reading_count"] == 1


def test_events_are_persisted_in_database():
    event = {
        "event_id": "event-persist-001",
        "truck_id": "TRUCK-PERSIST",
        "temperature": 32.0,
        "timestamp": "2026-10-16T12:00:00Z",
    }

    response = client.post("/api/v1/events", json=event)

    assert response.json()["accepted"] is True
    assert routes.repository.get_event_count() == 1


def test_database_rejects_duplicate_event_id():
    first = {
        "event_id": "shared-event-id",
        "truck_id": "TRUCK-A",
        "temperature": 25.0,
        "timestamp": "2026-10-16T12:00:00Z",
    }

    second = {
        "event_id": "shared-event-id",
        "truck_id": "TRUCK-B",
        "temperature": 35.0,
        "timestamp": "2026-10-16T12:01:00Z",
    }

    client.post("/api/v1/events", json=first)
    response = client.post("/api/v1/events", json=second)

    assert response.json()["accepted"] is False
    assert routes.repository.get_event_count() == 1


def test_events_survive_repository_reinitialization(tmp_path):
    db_path = tmp_path / "persistent_streamforge.db"

    first_repository = EventRepository(db_path)

    from backend.app.schemas.events import TemperatureEvent

    event = TemperatureEvent(
        event_id="event-restart-001",
        truck_id="TRUCK-RESTART",
        temperature=31.5,
    )

    assert first_repository.add_event(event) is True

    # Simulate opening the same database again.
    second_repository = EventRepository(db_path)

    assert second_repository.get_event_count() == 1



def test_worker_stats_endpoint():
    response = client.get("/api/v1/worker/stats")

    assert response.status_code == 200

    data = response.json()

    assert data["pending"] == 0
    assert data["processing"] == 0
    assert data["processed"] == 0
    assert data["failed"] == 0
    assert data["total"] == 0

    assert "latest_batch" in data
    assert data["latest_batch"]["found"] == 0
    assert data["latest_batch"]["processing_time_ms"] >= 0
    assert data["latest_batch"]["average_latency_ms"] >= 0


def test_list_trucks_endpoint():
    client.post(
        "/api/v1/events",
        json={
            "event_id": "event-list-1",
            "truck_id": "TRK-16548",
            "temperature": -18.2,
            "timestamp": "2026-10-16T12:00:00Z",
        },
    )
    client.post(
        "/api/v1/events",
        json={
            "event_id": "event-list-2",
            "truck_id": "TRK-16548",
            "temperature": -17.8,
            "timestamp": "2026-10-16T12:01:00Z",
        },
    )

    response = client.get("/api/v1/trucks?limit=10")
    assert response.status_code == 200
    data = response.json()
    assert data["count"] == 1
    assert data["trucks"][0]["truck_id"] == "TRK-16548"
    assert data["trucks"][0]["current_temperature"] == -17.8
    assert data["trucks"][0]["average_temperature"] == -18.0
    assert data["trucks"][0]["reading_count"] == 2

