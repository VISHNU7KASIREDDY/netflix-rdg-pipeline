"""
app/consumer/graph_consumer.py
================================
Async Kafka consumer — the main event loop of the Data Mesh service.

Responsibilities (and ONLY these responsibilities)
--------------------------------------------------
1. Poll messages from the ``graph-records`` topic.
2. Pass raw bytes to the validator.
3. Pass validated records to the router (which calls the writer).
4. On write failure: delegate to the retry manager.
5. On retry exhaustion: delegate to the DLQ publisher.
6. On invalid message: delegate to the invalid publisher.
7. Commit the Kafka offset ONLY after a safe outcome (success or DLQ/invalid).
8. Update Prometheus metrics and emit a structured log line per message.

What this class does NOT do
---------------------------
• No Neo4j / database logic.
• No routing decisions.
• No retry logic (delegated to retry_manager).
• No validation logic (delegated to record_validator).

Offset commit strategy
-----------------------
We use ``enable_auto_commit=False`` and call ``consumer.commit()`` manually.
An offset is committed ONLY after one of:
    (a) Successful write to Neo4j.
    (b) Message published to DLQ (after max retries).
    (c) Message published to invalid topic (schema validation failure).

This guarantees at-least-once delivery: if the service crashes between
poll and commit, the message is re-delivered on restart.  The Neo4j MERGE
operation is idempotent, so duplicate delivery is safe.

Netflix equivalent
------------------
Netflix consumers use a custom offset commit manager that tracks per-partition
watermarks separately from the Kafka commit API, enabling fine-grained
exactly-once semantics combined with parallelism within a partition.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING

import structlog
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from app.config.settings import Settings
from app.dlq.dlq_publisher import DLQPublisher, InvalidPublisher
from app.metrics.prometheus_metrics import (
    consumer_lag,
    processing_latency_seconds,
    records_failed_total,
    records_processed_total,
    records_received_total,
)
from app.retry.retry_manager import with_retry
from app.router.record_router import RecordRouter
from app.utils.logging import get_logger
from app.validators.record_validator import validate

if TYPE_CHECKING:
    pass

log = get_logger(__name__)


class GraphConsumer:
    """
    Async Kafka consumer for the ``graph-records`` topic.

    Lifecycle
    ---------
    1. ``start()``  — called once during FastAPI lifespan startup
    2. ``_run()``   — runs as a background asyncio.Task
    3. ``stop()``   — called during FastAPI lifespan shutdown (graceful)

    Usage
    -----
        consumer = GraphConsumer(settings, router, dlq_pub, invalid_pub)
        task = asyncio.create_task(consumer.start())
        # ... later ...
        await consumer.stop()
    """

    def __init__(
        self,
        settings: Settings,
        router: RecordRouter,
        dlq_publisher: DLQPublisher,
        invalid_publisher: InvalidPublisher,
    ) -> None:
        self._settings = settings
        self._router = router
        self._dlq_publisher = dlq_publisher
        self._invalid_publisher = invalid_publisher

        self._consumer: AIOKafkaConsumer | None = None
        self._running: bool = False
        self._task: asyncio.Task | None = None

    # ── Public interface ──────────────────────────────────────────────────────

    @property
    def is_running(self) -> bool:
        """True if the consumer loop is active."""
        return self._running and (self._task is not None) and not self._task.done()

    async def start(self) -> None:
        """
        Create the AIOKafkaConsumer, start it, and launch the consume loop
        as a background task.

        Called once by the FastAPI lifespan context manager.
        """
        s = self._settings
        self._consumer = AIOKafkaConsumer(
            s.kafka_graph_records_topic,
            bootstrap_servers=s.kafka_bootstrap_servers,
            group_id=s.data_mesh_consumer_group_id,
            auto_offset_reset=s.kafka_auto_offset_reset,
            enable_auto_commit=False,          # ← manual offset management
            session_timeout_ms=s.kafka_session_timeout_ms,
            heartbeat_interval_ms=s.kafka_heartbeat_interval_ms,
            value_deserializer=None,           # raw bytes; we decode ourselves
            # fetch_max_bytes controls max data per poll — default 50MB
        )
        await self._consumer.start()
        self._running = True
        log.info(
            "kafka_consumer_started",
            topic=s.kafka_graph_records_topic,
            group_id=s.data_mesh_consumer_group_id,
            bootstrap_servers=s.kafka_bootstrap_servers,
        )
        self._task = asyncio.create_task(self._run(), name="graph-consumer")

    async def stop(self) -> None:
        """
        Gracefully stop the consumer loop and close the Kafka connection.

        Called during FastAPI lifespan teardown.  Waits up to 10 seconds
        for the current message to finish processing before forcing shutdown.
        """
        self._running = False
        if self._task and not self._task.done():
            try:
                await asyncio.wait_for(self._task, timeout=10.0)
            except asyncio.TimeoutError:
                log.warning("consumer_stop_timeout", message="Forcing consumer shutdown.")
                self._task.cancel()

        if self._consumer:
            await self._consumer.stop()
            self._consumer = None
            log.info("kafka_consumer_stopped")

    async def health_check(self) -> bool:
        """Return True if the consumer is running and assigned partitions."""
        if not self._consumer or not self.is_running:
            return False
        try:
            assignment = self._consumer.assignment()
            return len(assignment) > 0
        except Exception:  # noqa: BLE001
            return False

    # ── Internal consume loop ─────────────────────────────────────────────────

    async def _run(self) -> None:
        """
        Main consume loop.

        Runs until ``stop()`` sets ``self._running = False`` or an
        unrecoverable error terminates the task.
        """
        log.info("consume_loop_started")
        try:
            async for msg in self._consumer:  # type: ignore[union-attr]
                if not self._running:
                    break
                await self._process_message(msg)
        except asyncio.CancelledError:
            log.info("consume_loop_cancelled")
        except Exception as exc:  # noqa: BLE001
            log.critical(
                "consume_loop_fatal_error",
                error=str(exc),
                exc_info=True,
            )
            self._running = False
            raise
        finally:
            log.info("consume_loop_stopped")

    async def _process_message(self, msg: object) -> None:
        """
        Process a single Kafka message end-to-end.

        Steps:
        1. Decode + count
        2. Validate
        3. Route (with retry)
        4. Commit offset
        5. Log + metrics
        """
        t_start = time.perf_counter()
        record_type = "UNKNOWN"
        retry_count = 0
        outcome = "success"

        # ── Step 1: decode ────────────────────────────────────────────────────
        raw_bytes: bytes = msg.value  # type: ignore[attr-defined]
        partition: int = msg.partition  # type: ignore[attr-defined]
        offset: int = msg.offset  # type: ignore[attr-defined]
        topic: str = msg.topic  # type: ignore[attr-defined]

        records_received_total.labels(topic=topic).inc()

        # Bind per-message context for all subsequent log calls in this scope
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(
            partition=partition,
            offset=offset,
            topic=topic,
        )

        try:
            raw_dict = json.loads(raw_bytes.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            log.warning(
                "message_decode_failed",
                error=str(exc),
                raw_preview=raw_bytes[:120],
            )
            await self._invalid_publisher.publish(
                raw_bytes,
                reason=f"JSON decode error: {exc}",
            )
            await self._commit(msg)
            processing_latency_seconds.labels(
                record_type="UNKNOWN", outcome="invalid"
            ).observe(time.perf_counter() - t_start)
            return

        # ── Step 2: validate ──────────────────────────────────────────────────
        result = await validate(raw_dict)

        if not result.is_valid:
            await self._invalid_publisher.publish(
                raw_bytes,
                reason=result.error_summary,
            )
            await self._commit(msg)
            processing_latency_seconds.labels(
                record_type="UNKNOWN", outcome="invalid"
            ).observe(time.perf_counter() - t_start)
            return

        record = result.record  # type: ignore[assignment]
        record_type = record.type

        # ── Step 3: route with retry ──────────────────────────────────────────
        _retry_counter = [0]

        async def _write_attempt() -> None:
            _retry_counter[0] += 1
            await self._router.route(record)

        try:
            await with_retry(
                _write_attempt,
                max_attempts=self._settings.retry_max_attempts,
                base_delay=self._settings.retry_base_delay_seconds,
                record_type=record_type,
            )
            retry_count = _retry_counter[0] - 1   # subtract first attempt
            records_processed_total.labels(
                record_type=record_type,
                destination="neo4j",
            ).inc()

        except Exception as exc:  # noqa: BLE001
            retry_count = _retry_counter[0] - 1
            outcome = "dlq"
            records_failed_total.labels(
                record_type=record_type,
                reason=type(exc).__name__,
            ).inc()
            await self._dlq_publisher.publish(
                raw_bytes,
                reason=str(exc),
                record_type=record_type,
                retry_attempts=_retry_counter[0],
            )

        # ── Step 4: commit offset ─────────────────────────────────────────────
        await self._commit(msg)

        # ── Step 5: log + metrics ─────────────────────────────────────────────
        elapsed = time.perf_counter() - t_start
        processing_latency_seconds.labels(
            record_type=record_type,
            outcome=outcome,
        ).observe(elapsed)

        log_method = log.info if outcome == "success" else log.error
        log_method(
            "record_processed",
            record_id=record.record_id,
            record_type=record_type,
            processing_time_ms=round(elapsed * 1000, 2),
            retry_count=retry_count,
            status=outcome,
            partition=partition,
            offset=offset,
        )

        # Update lag gauge
        await self._update_lag(topic, partition, offset)

    async def _commit(self, msg: object) -> None:
        """Commit the offset for this specific message."""
        if self._consumer:
            tp = TopicPartition(
                topic=msg.topic,       # type: ignore[attr-defined]
                partition=msg.partition,  # type: ignore[attr-defined]
            )
            await self._consumer.commit({tp: msg.offset + 1})  # type: ignore[attr-defined]

    async def _update_lag(self, topic: str, partition: int, current_offset: int) -> None:
        """Best-effort consumer lag gauge update."""
        try:
            if not self._consumer:
                return
            tp = TopicPartition(topic=topic, partition=partition)
            end_offsets = await self._consumer.end_offsets([tp])
            high_watermark = end_offsets.get(tp, current_offset + 1)
            lag = max(0, high_watermark - current_offset - 1)
            consumer_lag.labels(topic=topic, partition=str(partition)).set(lag)
        except Exception:  # noqa: BLE001
            pass   # Never let a metrics update block message processing
