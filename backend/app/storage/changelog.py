"""Kafka changelog backup and cross-worker RocksDB state recovery."""

from typing import Any

from backend.app.storage.state_store import RocksDBStateStore
from backend.app.streaming.event_time_windows import EventTimeWindowAggregator


CHANGELOG_TOPIC = "streamforge-rocksdb-changelog"


def build_changelog_record(
    event_id: str,
    truck_id: str,
    truck_windows: dict[str, dict[str, dict[str, Any]]],
    watermark: str | None,
) -> dict[str, Any]:
    """Build a deterministic Kafka changelog record for a truck's window state."""
    return {
        "message_id": f"{event_id}:changelog",
        "topic": CHANGELOG_TOPIC,
        "key": truck_id,
        "value": {
            "event_id": event_id,
            "truck_id": truck_id,
            "windows": truck_windows,
            "watermark": watermark,
        },
    }


class ChangelogReplayer:
    """Replay Kafka changelog records into a fresh RocksDB state store."""

    def __init__(self, state_store: RocksDBStateStore) -> None:
        self.state_store = state_store

    def replay(self, records: list[dict[str, Any]]) -> dict[str, int]:
        """Restore windows, watermarks, and seen event IDs from changelog records."""
        windows: dict[str, dict[str, dict[str, Any]]] = (
            self.state_store.get(EventTimeWindowAggregator.WINDOWS_KEY) or {}
        )
        watermarks: dict[str, str] = (
            self.state_store.get(EventTimeWindowAggregator.WATERMARKS_KEY) or {}
        )
        seen_ids: set[str] = set(
            self.state_store.get(EventTimeWindowAggregator.SEEN_IDS_KEY) or []
        )

        replayed_count = 0

        for record in records:
            payload = record.get("value", record)
            truck_id = payload.get("truck_id")
            if not truck_id:
                continue

            event_id = payload.get("event_id")
            if event_id:
                seen_ids.add(event_id)

            truck_windows = payload.get("windows")
            if truck_windows:
                windows[truck_id] = truck_windows
            elif truck_id in windows:
                del windows[truck_id]

            watermark = payload.get("watermark")
            if watermark:
                watermarks[truck_id] = watermark

            replayed_count += 1

        self.state_store.write_batch(
            puts={
                EventTimeWindowAggregator.WINDOWS_KEY: windows,
                EventTimeWindowAggregator.WATERMARKS_KEY: watermarks,
                EventTimeWindowAggregator.SEEN_IDS_KEY: sorted(seen_ids),
            }
        )

        return {
            "replayed_records": replayed_count,
            "restored_trucks": len(windows),
            "restored_seen_ids": len(seen_ids),
        }
