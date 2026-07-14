import os


def get_producer_config() -> dict:
    """
    Build and return the confluent-kafka Producer configuration dictionary.

    Settings are tuned for reliability and throughput, with idempotent delivery
    to prevent duplicate events.
    """
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    return {
        # Connection
        "bootstrap.servers": bootstrap_servers,

        # Reliability — acks=all means all in-sync replicas must acknowledge before
        # the message is considered successfully sent. No data loss on broker failure.
        "acks": "all",

        # Idempotence — prevents duplicate messages when retrying after a timeout.
        # The broker assigns each producer a unique ID and sequence numbers.
        "enable.idempotence": True,

        # Retry settings
        "retries": 10,
        "retry.backoff.ms": 100,
        "delivery.timeout.ms": 30000,

        # Throughput — wait up to 5ms before sending, hoping to batch more messages.
        # Trade-off: slight latency increase for better network efficiency.
        "linger.ms": 5,
        "batch.size": 65536,        # 64KB per batch
        "compression.type": "snappy",

        # Memory
        "buffer.memory": 33554432,  # 32MB internal buffer

        # Required when idempotence is enabled
        "max.in.flight.requests.per.connection": 5,

        # Emit internal stats every 5 seconds via stats_cb
        "statistics.interval.ms": 5000,
    }


def get_consumer_config_reference() -> dict:
    """
    Reference consumer configuration for the PyFlink KafkaSource.

    In PyFlink, pass these properties via:
        KafkaSource.builder().set_properties(props)
    """
    return {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),

        # All consumers in the same group share partitions. Each partition is
        # consumed by exactly one consumer in the group at any time.
        "group.id": os.getenv("KAFKA_CONSUMER_GROUP_ID", "flink-graph-consumer-group"),

        # Start from the oldest available message when no committed offset exists.
        "auto.offset.reset": os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest"),

        # Flink manages offset commits itself during checkpointing.
        # Auto-commit must be disabled to avoid committing before processing completes.
        "enable.auto.commit": "false",

        "session.timeout.ms": "30000",
        "max.poll.interval.ms": "300000",
        "fetch.min.bytes": "1",
        "fetch.max.wait.ms": "500",
        "max.partition.fetch.bytes": "1048576",
        "heartbeat.interval.ms": "3000",
    }
