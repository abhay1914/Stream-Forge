"""Tests for Kafka changelog backup and cross-worker RocksDB recovery."""

from backend.app.storage.changelog import (
    CHANGELOG_TOPIC,
    ChangelogReplayer,
    build_changelog_record,
)
from backend.app.storage.state_store import RocksDBStateStore
from backend.app.streaming.event_time_windows import EventTimeWindowAggregator


def test_changelog_replays_running_window_to_replacement_worker(tmp_path):
    """Simulate Worker #4 crash mid-window and verify Worker #5 recovers exact average."""
    worker4_store = RocksDBStateStore(tmp_path / "worker4-rocksdb")
    worker4_agg = EventTimeWindowAggregator(
        window_minutes=5,
        allowed_lateness_minutes=1,
        state_store=worker4_store,
    )

    changelog_stream = []

    events_before_crash = [
        {
            "event_id": "evt-w4-1",
            "truck_id": "TRK-400",
            "temperature": 10.0,
            "timestamp": "2026-10-16T12:00:10Z",
        },
        {
            "event_id": "evt-w4-2",
            "truck_id": "TRK-400",
            "temperature": 20.0,
            "timestamp": "2026-10-16T12:01:20Z",
        },
    ]

    for evt in events_before_crash:
        worker4_agg.process(evt)
        state = worker4_agg.export_truck_state("TRK-400")
        record = build_changelog_record(
            event_id=evt["event_id"],
            truck_id="TRK-400",
            truck_windows=state["windows"],
            watermark=state["watermark"],
        )
        assert record["topic"] == CHANGELOG_TOPIC
        changelog_stream.append(record)

    # Worker #4 crashes and loses its local disk; Worker #5 boots with a clean RocksDB.
    worker4_store.close()
    worker5_store = RocksDBStateStore(tmp_path / "worker5-rocksdb")
    replayer = ChangelogReplayer(worker5_store)
    replay_stats = replayer.replay(changelog_stream)

    assert replay_stats["replayed_records"] == 2
    assert replay_stats["restored_trucks"] == 1
    assert replay_stats["restored_seen_ids"] == 2

    worker5_agg = EventTimeWindowAggregator(
        window_minutes=5,
        allowed_lateness_minutes=1,
        state_store=worker5_store,
    )

    # Re-delivering an already processed event must be deduplicated.
    dup = worker5_agg.process(events_before_crash[1])
    assert dup["status"] == "duplicate"

    # Third reading inside same 5m window + a closing event past watermark.
    worker5_agg.process(
        {
            "event_id": "evt-w5-3",
            "truck_id": "TRK-400",
            "temperature": 30.0,
            "timestamp": "2026-10-16T12:02:30Z",
        }
    )

    closing = worker5_agg.process(
        {
            "event_id": "evt-w5-close",
            "truck_id": "TRK-400",
            "temperature": 25.0,
            "timestamp": "2026-10-16T12:07:00Z",
        }
    )

    worker5_store.close()

    assert len(closing["finalized_windows"]) == 1
    window = closing["finalized_windows"][0]
    assert window["reading_count"] == 3
    assert window["average_temperature"] == 20.0
