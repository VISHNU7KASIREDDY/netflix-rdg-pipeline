"""
app/metrics/prometheus_metrics.py
==================================
All Prometheus metrics for the Data Mesh service.

Metrics are defined as module-level singletons so they are shared across
the entire process.  Prometheus client handles thread/async safety internally.

Netflix equivalent
------------------
Netflix uses Atlas (their internal time-series metrics platform) with a
Spectator client.  The metric naming and labeling conventions below mirror
Netflix's approach: service-prefixed, verb-noun names, low-cardinality labels.

Available metrics
-----------------
records_received_total       Counter   Every message polled from Kafka
records_processed_total      Counter   Successfully persisted to Neo4j
records_failed_total         Counter   Routed to DLQ after max retries
records_retried_total        Counter   Each individual retry attempt
neo4j_write_latency_seconds  Histogram Time (s) for each Neo4j write operation
processing_latency_seconds   Histogram End-to-end time (s) per Kafka message
consumer_lag                 Gauge     Number of messages behind head of partition
dlq_messages_total           Counter   Messages published to DLQ topic
invalid_messages_total       Counter   Messages that failed Pydantic validation
"""

from prometheus_client import Counter, Gauge, Histogram

# ── Ingestion counters ────────────────────────────────────────────────────────

records_received_total = Counter(
    name="records_received_total",
    documentation=(
        "Total number of graph records polled from the Kafka topic. "
        "Incremented before any processing begins."
    ),
    labelnames=["topic"],
)

records_processed_total = Counter(
    name="records_processed_total",
    documentation=(
        "Total number of graph records successfully written to a destination "
        "store (e.g. Neo4j). Offset is committed after this increments."
    ),
    labelnames=["record_type", "destination"],
)

records_failed_total = Counter(
    name="records_failed_total",
    documentation=(
        "Total number of graph records that exhausted all retry attempts and "
        "were published to the Dead Letter Queue."
    ),
    labelnames=["record_type", "reason"],
)

records_retried_total = Counter(
    name="records_retried_total",
    documentation=(
        "Total number of individual retry attempts. A single message can "
        "contribute multiple increments (up to RETRY_MAX_ATTEMPTS - 1)."
    ),
    labelnames=["record_type"],
)

invalid_messages_total = Counter(
    name="invalid_messages_total",
    documentation=(
        "Total number of messages that failed Pydantic schema validation. "
        "These are routed to the graph-records-invalid topic, not the DLQ."
    ),
    labelnames=["validation_error"],
)

dlq_messages_total = Counter(
    name="dlq_messages_total",
    documentation=(
        "Total number of messages successfully published to the Dead Letter "
        "Queue topic (graph-records-dlq)."
    ),
    labelnames=["record_type"],
)

# ── Latency histograms ────────────────────────────────────────────────────────
#
# Bucket boundaries are chosen based on expected Neo4j write p99 latencies
# (<10ms for MERGE on indexed properties) and max total processing time
# including retries (<60s worst-case with 5 retries at exponential backoff).

_NEO4J_LATENCY_BUCKETS = (
    0.001, 0.005, 0.010, 0.025, 0.050,
    0.100, 0.250, 0.500, 1.000, 2.500, 5.000,
)

_PROCESSING_LATENCY_BUCKETS = (
    0.010, 0.050, 0.100, 0.500, 1.000, 2.500,
    5.000, 10.0, 30.0, 60.0,
)

neo4j_write_latency_seconds = Histogram(
    name="neo4j_write_latency_seconds",
    documentation=(
        "Time in seconds for a single Neo4j write operation (MERGE). "
        "Excludes retry delays; measures only the driver round-trip."
    ),
    labelnames=["operation"],       # "write_node" | "write_edge"
    buckets=_NEO4J_LATENCY_BUCKETS,
)

processing_latency_seconds = Histogram(
    name="processing_latency_seconds",
    documentation=(
        "End-to-end processing time in seconds per Kafka message, from poll "
        "to offset commit. Includes all retry delays."
    ),
    labelnames=["record_type", "outcome"],   # outcome: "success" | "dlq" | "invalid"
    buckets=_PROCESSING_LATENCY_BUCKETS,
)

# ── Consumer state gauge ──────────────────────────────────────────────────────

consumer_lag = Gauge(
    name="consumer_lag",
    documentation=(
        "Current consumer lag — number of messages behind the latest offset "
        "on the graph-records topic partition. Updated after each poll."
    ),
    labelnames=["topic", "partition"],
)
