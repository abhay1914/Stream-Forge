"""Prometheus metrics instrumentation for StreamForge Python workers."""

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

REGISTRY = CollectorRegistry()

EVENTS_INGESTED_TOTAL = Counter(
    "streamforge_events_ingested_total",
    "Total IoT truck temperature events received by StreamForge",
    ["status"],
    registry=REGISTRY,
)

EVENTS_PROCESSED_TOTAL = Counter(
    "streamforge_events_processed_total",
    "Total temperature events processed by Python workers",
    ["worker"],
    registry=REGISTRY,
)

EVENTS_FILTERED_TOTAL = Counter(
    "streamforge_events_filtered_total",
    "Total events filtered out by stream predicates (temperature <= 0)",
    registry=REGISTRY,
)

EVENTS_LATE_TOTAL = Counter(
    "streamforge_events_late_total",
    "Total late-arriving events routed past watermark allowed lateness",
    registry=REGISTRY,
)

WINDOWS_FINALIZED_TOTAL = Counter(
    "streamforge_windows_finalized_total",
    "Total 5-minute event-time rolling windows finalized",
    registry=REGISTRY,
)

CONSUMER_LAG = Gauge(
    "streamforge_consumer_lag",
    "Current unprocessed event lag across pending and in-flight events",
    registry=REGISTRY,
)

WORKER_THROUGHPUT_EPS = Gauge(
    "streamforge_throughput_events_per_second",
    "Latest observed Python worker batch throughput in events/sec",
    registry=REGISTRY,
)

PROCESSING_LATENCY_SECONDS = Histogram(
    "streamforge_processing_latency_seconds",
    "Per-event processing latency in seconds",
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5),
    registry=REGISTRY,
)


def record_event_ingested(accepted: bool) -> None:
    """Record an API event ingestion attempt."""
    EVENTS_INGESTED_TOTAL.labels(
        status="accepted" if accepted else "duplicate"
    ).inc()


def record_worker_batch(summary: dict) -> None:
    """Update Prometheus counters and gauges from a worker batch summary."""
    processed = int(summary.get("processed", 0))
    processing_time_ms = float(summary.get("processing_time_ms", 0.0))
    average_latency_ms = float(summary.get("average_latency_ms", 0.0))

    if processed > 0:
        EVENTS_PROCESSED_TOTAL.labels(worker="api-worker").inc(processed)

    if processing_time_ms > 0 and processed > 0:
        WORKER_THROUGHPUT_EPS.set(round(processed / (processing_time_ms / 1000.0), 2))

    if average_latency_ms > 0:
        PROCESSING_LATENCY_SECONDS.observe(average_latency_ms / 1000.0)


def record_faust_event(
    status: str,
    finalized_window_count: int = 0,
    latency_seconds: float | None = None,
) -> None:
    """Record a single Faust streaming worker event outcome."""
    if status == "filtered":
        EVENTS_FILTERED_TOTAL.inc()
    elif status == "late":
        EVENTS_LATE_TOTAL.inc()
    elif status == "accepted":
        EVENTS_PROCESSED_TOTAL.labels(worker="faust-worker").inc()

    if finalized_window_count > 0:
        WINDOWS_FINALIZED_TOTAL.inc(finalized_window_count)

    if latency_seconds is not None and latency_seconds >= 0:
        PROCESSING_LATENCY_SECONDS.observe(latency_seconds)


def sync_queue_gauges(status_counts: dict) -> None:
    """Sync Prometheus consumer lag gauge from repository event status counts."""
    pending = int(status_counts.get("pending", 0))
    processing = int(status_counts.get("processing", 0))
    CONSUMER_LAG.set(pending + processing)


def render_prometheus_metrics() -> tuple[bytes, str]:
    """Return latest Prometheus text payload and content type."""
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST
