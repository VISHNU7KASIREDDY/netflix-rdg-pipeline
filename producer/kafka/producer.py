import json
import time
from typing import Any, Optional

import orjson
from confluent_kafka import Producer, KafkaError, KafkaException

from producer.kafka.config import get_producer_config
from utils.logger import get_logger

logger = get_logger(__name__)


class KafkaEventProducer:
    """
    Thread-safe Kafka event producer wrapping confluent-kafka's Producer.

    Responsibilities:
        - Initialize and hold the Kafka Producer connection
        - Serialize Python dicts to JSON bytes before sending
        - Log delivery confirmations and errors via the delivery callback
        - Flush pending messages on shutdown to avoid message loss

    Usage:
        producer = KafkaEventProducer()
        producer.produce(topic="movie-events", key="user_1", value=event_dict)
        producer.flush()  # Call on shutdown
    """

    def __init__(self) -> None:
        config = get_producer_config()
        self._producer = Producer(config)
        logger.info(
            "KafkaEventProducer initialized | bootstrap=%s",
            config["bootstrap.servers"],
        )

    def _delivery_callback(
        self,
        error: Optional[KafkaError],
        message: Any,
    ) -> None:
        """
        Called by the Kafka client thread for every delivered or failed message.
        This is asynchronous — it fires after the broker acknowledges receipt.
        """
        if error is not None:
            logger.error(
                "Message delivery FAILED | topic=%s | key=%s | error=%s",
                message.topic(),
                message.key().decode("utf-8") if message.key() else "None",
                error,
            )
        else:
            logger.debug(
                "Message delivered | topic=%s | partition=%d | offset=%d | key=%s",
                message.topic(),
                message.partition(),
                message.offset(),
                message.key().decode("utf-8") if message.key() else "None",
            )

    def produce(
        self,
        topic: str,
        value: dict,
        key: Optional[str] = None,
    ) -> None:
        """
        Serialize and publish an event dictionary to a Kafka topic.

        Args:
            topic:  Target Kafka topic name.
            value:  Python dict to serialize as JSON.
            key:    Optional partition key. Events with the same key land
                    in the same partition, guaranteeing ordering per key.
                    We use "user_{userId}" so all events for one user
                    are processed in order.
        """
        try:
            message_bytes: bytes = orjson.dumps(value)
            key_bytes: Optional[bytes] = key.encode("utf-8") if key else None

            # Non-blocking produce — message goes into an internal buffer.
            # The actual network send happens asynchronously in a background thread.
            self._producer.produce(
                topic=topic,
                key=key_bytes,
                value=message_bytes,
                on_delivery=self._delivery_callback,
            )

            # Serve delivery callbacks without blocking
            self._producer.poll(0)

            logger.info(
                "Event queued | topic=%-20s | action=%-8s | key=%s",
                topic,
                value.get("action", "UNKNOWN"),
                key or "None",
            )

        except KafkaException as exc:
            logger.error(
                "KafkaException while producing | topic=%s | error=%s",
                topic,
                exc,
            )
            raise

        except BufferError:
            # Producer queue is full — producing faster than the broker can accept.
            logger.warning(
                "Producer queue is full, waiting for delivery... | topic=%s",
                topic,
            )
            self._producer.poll(1)
            raise

    def flush(self, timeout: float = 10.0) -> int:
        """
        Block until all queued messages have been delivered or timeout expires.

        Args:
            timeout: Maximum seconds to wait.

        Returns:
            Number of messages still in queue after timeout (0 means all delivered).
        """
        logger.info("Flushing Kafka producer (timeout=%.1fs)...", timeout)
        remaining = self._producer.flush(timeout=timeout)
        if remaining > 0:
            logger.warning("%d messages still in queue after flush timeout", remaining)
        else:
            logger.info("All messages flushed successfully")
        return remaining

    def __del__(self) -> None:
        """Ensure flush on garbage collection."""
        try:
            self._producer.flush(5)
        except Exception:
            pass


_producer_instance: Optional[KafkaEventProducer] = None


def get_producer() -> KafkaEventProducer:
    """
    Dependency injection provider for FastAPI.

    Returns the module-level producer singleton, creating it if not yet initialized.
    One producer per process, shared across all request handlers.
    """
    global _producer_instance
    if _producer_instance is None:
        _producer_instance = KafkaEventProducer()
    return _producer_instance
