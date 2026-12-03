"""Mid-project multi-partition throughput audit benchmark (target: 100,000 events/sec)."""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor
import os
from time import perf_counter

DEFAULT_TOTAL_EVENTS = 200_000
DEFAULT_PARTITIONS = 20
TARGET_EVENTS_PER_SEC = 100_000


def _process_partition_batch(args: tuple[int, int, int]) -> dict[str, int]:
    """Process a single local partition shard: Consume -> Filter (Temp > 0) -> 5m Window."""
    partition_id, event_count, trucks_per_partition = args
    base_ts = 1_760_000_000  # fixed epoch anchor (seconds)
    window_size = 300  # 5-minute tumbling window

    # Per-truck rolling sum & count inside the current 5-minute event-time window.
    window_sums: dict[int, float] = {}
    window_counts: dict[int, int] = {}
    window_starts: dict[int, int] = {}

    accepted = 0
    filtered = 0
    finalized_windows = 0

    for idx in range(event_count):
        truck_num = (partition_id * trucks_per_partition) + (idx % trucks_per_partition)
        # 5% of readings simulate <= 0 filtered events; 95% pass Filter (Temp > 0).
        temp = -2.0 if (idx % 20 == 0) else 2.0 + ((idx % 120) * 0.1)
        if temp <= 0.0:
            filtered += 1
            continue

        event_ts = base_ts + ((idx // trucks_per_partition) * 10)
        window_start = (event_ts // window_size) * window_size

        prev_start = window_starts.get(truck_num)
        if prev_start is None:
            window_starts[truck_num] = window_start
            window_sums[truck_num] = temp
            window_counts[truck_num] = 1
        elif window_start == prev_start:
            window_sums[truck_num] += temp
            window_counts[truck_num] += 1
        else:
            # Finalize completed 5-minute rolling average and open new window.
            _ = window_sums[truck_num] / window_counts[truck_num]
            finalized_windows += 1
            window_starts[truck_num] = window_start
            window_sums[truck_num] = temp
            window_counts[truck_num] = 1

        accepted += 1

    return {
        "partition_id": partition_id,
        "processed": event_count,
        "accepted": accepted,
        "filtered": filtered,
        "finalized_windows": finalized_windows,
    }


def run_benchmark(
    total_events: int = DEFAULT_TOTAL_EVENTS,
    partitions: int = DEFAULT_PARTITIONS,
    workers: int | None = None,
    trucks_per_partition: int = 2500,
) -> dict[str, float | int | bool]:
    """Run a parallel multi-partition throughput audit across local CPU cores."""
    if total_events <= 0 or partitions <= 0:
        raise ValueError("total_events and partitions must be positive")

    worker_count = workers or min(partitions, max(1, os.cpu_count() or 4))
    base_share = total_events // partitions
    remainder = total_events % partitions

    tasks = [
        (
            partition_id,
            base_share + (1 if partition_id < remainder else 0),
            trucks_per_partition,
        )
        for partition_id in range(partitions)
    ]

    started = perf_counter()
    if worker_count == 1:
        results = [_process_partition_batch(task) for task in tasks]
    else:
        with ProcessPoolExecutor(max_workers=worker_count) as executor:
            results = list(executor.map(_process_partition_batch, tasks))
    elapsed_seconds = max(perf_counter() - started, 1e-6)

    processed = sum(r["processed"] for r in results)
    accepted = sum(r["accepted"] for r in results)
    filtered = sum(r["filtered"] for r in results)
    finalized_windows = sum(r["finalized_windows"] for r in results)
    events_per_sec = round(processed / elapsed_seconds, 2)

    return {
        "total_events": processed,
        "accepted_events": accepted,
        "filtered_events": filtered,
        "finalized_windows": finalized_windows,
        "partitions": partitions,
        "workers": worker_count,
        "elapsed_seconds": round(elapsed_seconds, 4),
        "events_per_sec": events_per_sec,
        "target_events_per_sec": TARGET_EVENTS_PER_SEC,
        "meets_100k_target": events_per_sec >= TARGET_EVENTS_PER_SEC,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="StreamForge multi-partition 100k events/sec throughput audit"
    )
    parser.add_argument("--events", type=int, default=DEFAULT_TOTAL_EVENTS)
    parser.add_argument("--partitions", type=int, default=DEFAULT_PARTITIONS)
    parser.add_argument("--workers", type=int, default=None)
    args = parser.parse_args()

    report = run_benchmark(
        total_events=args.events,
        partitions=args.partitions,
        workers=args.workers,
    )

    print("=== StreamForge Multi-Partition Throughput Audit ===")
    print(f"Partitions         : {report['partitions']}")
    print(f"Worker Processes   : {report['workers']}")
    print(f"Total Events       : {report['total_events']:,}")
    print(f"Accepted (Temp > 0): {report['accepted_events']:,}")
    print(f"Filtered (Temp<=0) : {report['filtered_events']:,}")
    print(f"Finalized Windows  : {report['finalized_windows']:,}")
    print(f"Elapsed Time       : {report['elapsed_seconds']}s")
    print(f"Achieved Rate      : {report['events_per_sec']:,.2f} events/sec")
    print(
        f"100k Target Check  : "
        f"{'PASS' if report['meets_100k_target'] else 'BELOW TARGET'}"
    )


if __name__ == "__main__":
    main()
