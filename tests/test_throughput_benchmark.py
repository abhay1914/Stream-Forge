"""Tests for the multi-partition throughput audit benchmark."""

from simulator.throughput_benchmark import run_benchmark


def test_multi_partition_throughput_benchmark_runs_cleanly():
    report = run_benchmark(
        total_events=4000,
        partitions=4,
        workers=1,
        trucks_per_partition=100,
    )

    assert report["total_events"] == 4000
    assert report["partitions"] == 4
    assert report["accepted_events"] + report["filtered_events"] == 4000
    assert report["events_per_sec"] > 0
