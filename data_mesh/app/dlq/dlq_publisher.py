"""
app/dlq/dlq_publisher.py
=========================
Dead Letter Queue publisher for the Data Mesh service.

Responsibility
--------------
Publish unrecoverable messages to the ``graph-records-dlq`` Kafka topic so
that they are never lost and can be inspected / replayed later.

A message reaches the DLQ when:
    • All retry attempts are exhausted (Neo4j unavailable, query error, etc.)

A message goes to the *invalid* topic (not DLQ) when:
    • Pydantic validation fails (wrong schema, missing required field)

DLQ message format
------------------
The raw original bytes are forwarded unchanged so that downstream consumers
can re-parse them with any schema version.  Failure context is carried in
Kafka message headers rather than modifying the payload:

    X-Failure-Reason   : human-readable error summary
    X-Record-Type      : "NODE" | "EDGE" | "UNKNOWN"
    X-Failed-At        : ISO-8601 timestamp
    X-Retry-Attempts   : number of attempts made

Netflix equivalent
------------------
Netflix routes DLQ messages to a dedicated Kafka cluster with longer
retention (30 days) and an automated replay pipeline that re-injects them
during off-peak hours after the root cause is resolved.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

from aiokafka import AIOKafkaProducer

from app.metrics.prometheus_metrics import dlq_messages_total
from app.utils.logging import get_logger

log = get_logger(__name__)


class DLQPublisher:
    """
    Publishes failed records to the Dead Letter Queue Kafka topic.

    The publisher shares the same AIOKafkaProducer as the consumer to avoid
    creating a second TCP connection to the broker.
    """

    def __init__(
        self,
        producer: AIOKafkaProducer,
        dlq_topic: str,
    ) -> None:
        self._producer = producer
        self._dlq_topic = dlq_topic

    async def publish(
        self,
        raw_bytes: bytes,
        *,
        reason: str,
        record_type: str = "UNKNOWN",
        retry_attempts: int = 0,
    ) -> None:
        """
        Send ``raw_bytes`` to the DLQ topic with failure metadata headers.

        Parameters
        ----------
        raw_bytes:
            The original Kafka message value bytes, unmodified.
        reason:
            Human-readable description of why this message failed.
        record_type:
            "NODE", "EDGE", or "UNKNOWN" — used in metrics labels.
        retry_attempts:
            How many attempts were made before giving up.

        Notes
        -----
        This method is intentionally lenient: if the DLQ publish itself
        fails we log a CRITICAL error but do NOT raise, so the consumer
        can still commit the offset and continue.  Losing the DLQ publish
        is better than blocking the consumer indefinitely.
        """
        headers = [
            ("X-Failure-Reason",  reason.encode("utf-8")),
            ("X-Record-Type",     record_type.encode("utf-8")),
            ("X-Failed-At",       datetime.now(UTC).isoformat().encode("utf-8")),
            ("X-Retry-Attempts",  str(retry_attempts).encode("utf-8")),
            ("X-Service",         b"netflix-rdg-data-mesh"),
        ]

        try:
            await self._producer.send_and_wait(
                self._dlq_topic,
                value=raw_bytes,
                headers=headers,
            )
            dlq_messages_total.labels(record_type=record_type).inc()
            log.warning(
                "dlq_message_published",
                dlq_topic=self._dlq_topic,
                record_type=record_type,
                retry_attempts=retry_attempts,
                reason=reason,
            )
        except Exception as exc:  # noqa: BLE001
            log.critical(
                "dlq_publish_failed",
                dlq_topic=self._dlq_topic,
                record_type=record_type,
                error=str(exc),
                original_reason=reason,
                exc_info=True,
            )


class InvalidPublisher:
    """
    Publishes schema-invalid records to the ``graph-records-invalid`` topic.

    Separate from DLQPublisher because:
    • Invalid messages are a schema problem, not a transient infra failure.
    • They should never be retried — just inspected and the schema fixed.
    • They go to a different topic with different retention / alert rules.
    """

    def __init__(
        self,
        producer: AIOKafkaProducer,
        invalid_topic: str,
    ) -> None:
        self._producer = producer
        self._invalid_topic = invalid_topic

    async def publish(
        self,
        raw_bytes: bytes,
        *,
        reason: str,
    ) -> None:
        """
        Send ``raw_bytes`` to the invalid topic with failure metadata headers.

        Parameters
        ----------
        raw_bytes:
            The original Kafka message value bytes, unmodified.
        reason:
            Summary of the Pydantic validation error(s).
        """
        headers = [
            ("X-Failure-Reason", reason.encode("utf-8")),
            ("X-Failed-At",      datetime.now(UTC).isoformat().encode("utf-8")),
            ("X-Service",        b"netflix-rdg-data-mesh"),
        ]

        try:
            await self._producer.send_and_wait(
                self._invalid_topic,
                value=raw_bytes,
                headers=headers,
            )
            log.info(
                "invalid_message_published",
                invalid_topic=self._invalid_topic,
                reason=reason,
            )
        except Exception as exc:  # noqa: BLE001
            log.critical(
                "invalid_publish_failed",
                invalid_topic=self._invalid_topic,
                error=str(exc),
                exc_info=True,
            )
