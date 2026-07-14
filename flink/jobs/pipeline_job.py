import json
import os
import sys
import time
from typing import Any, Iterator

_FLINK_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_PROJECT_DIR = os.path.dirname(_FLINK_DIR)
for _path in [_FLINK_DIR, _PROJECT_DIR, "/opt/flink", "/opt/flink/jobs"]:
    if _path not in sys.path:
        sys.path.insert(0, _path)

try:
    from dotenv import load_dotenv
    load_dotenv(dotenv_path=os.path.join(_PROJECT_DIR, ".env"))
    load_dotenv(dotenv_path="/opt/flink/.env")
except ImportError:
    pass

try:
    from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
    from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
    from pyflink.common import WatermarkStrategy, Types
    from pyflink.common.serialization import SimpleStringSchema
    PYFLINK_AVAILABLE = True
except ImportError:
    PYFLINK_AVAILABLE = False
    print("PyFlink not available. Running in local simulation mode.")

from flink.processors.validation   import EventValidator
from flink.processors.normalization import EventNormalizer
from flink.processors.enrichment    import EventEnricher
from flink.processors.state         import UserStateManager
from graph.graph_builder             import GraphBuilder
from utils.logger                    import get_logger

logger = get_logger(__name__)


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_CONSUMER_GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP_ID", "flink-graph-consumer-group")
KAFKA_AUTO_OFFSET_RESET = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")
FLINK_PARALLELISM       = int(os.getenv("FLINK_PARALLELISM", "2"))

TOPICS = [
    os.getenv("KAFKA_TOPIC_MOVIE_EVENTS",  "movie-events"),
    os.getenv("KAFKA_TOPIC_SEARCH_EVENTS", "search-events"),
    os.getenv("KAFKA_TOPIC_USER_EVENTS",   "user-events"),
]

# Pipeline stage instances — instantiated at module level so they maintain
# state and counters across multiple function calls.
_validator     = EventValidator()
_normalizer    = EventNormalizer()
_enricher      = EventEnricher()
_state_mgr     = UserStateManager()
_graph_builder = GraphBuilder()


def stage1_deserialize(raw_message: str) -> dict:
    """
    Stage 1: Deserialize raw Kafka message string to Python dict.

    Invalid JSON is logged and returns an empty dict, which Stage 2 will reject.
    Flink operator type: MapFunction (1 input -> 1 output)
    """
    try:
        return json.loads(raw_message)
    except (json.JSONDecodeError, TypeError) as exc:
        logger.error("Stage 1 | JSON parse error: %s | raw=%s", exc, raw_message[:100])
        return {}


def stage2_validate(event: dict) -> bool:
    """
    Stage 2: Filter out invalid events.

    Returns True to pass the event downstream, False to discard it.
    Flink operator type: FilterFunction (1 input -> 0 or 1 output)
    """
    return _validator.is_valid(event)


def stage3_normalize(event: dict) -> dict:
    """
    Stage 3: Normalize field names and action strings to canonical form.
    Flink operator type: MapFunction (1 input -> 1 output)
    """
    return _normalizer.normalize(event)


def stage4_enrich(event: dict) -> dict:
    """
    Stage 4: Join event with movie and user metadata.
    Flink operator type: MapFunction (1 input -> 1 output)
    """
    return _enricher.enrich(event)


def stage5_stateful(event: dict) -> dict:
    """
    Stage 5: Update per-user stateful context and attach state snapshot.
    Flink operator type: ProcessFunction (keyed by userId)
    """
    return _state_mgr.process(event)


def stage6_graph_build(event: dict) -> None:
    """
    Stage 6: Convert the event into graph nodes and edges.
    Prints the updated graph after each event.
    Flink operator type: SinkFunction
    """
    _graph_builder.process_event(event)


def build_pipeline(env: "StreamExecutionEnvironment") -> None:
    """
    Construct the 6-stage PyFlink DataStream pipeline.

    Wires together:
        KafkaSource -> Stage 1 -> Stage 2 -> Stage 3 -> Stage 4 -> Stage 5 -> Stage 6

    The pipeline runs continuously until the job is cancelled.
    """
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(*TOPICS)
        .set_group_id(KAFKA_CONSUMER_GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .set_property("enable.auto.commit", "false")
        .set_property("isolation.level", "read_committed")
        .build()
    )

    raw_stream = env.from_source(
        source=kafka_source,
        watermark_strategy=WatermarkStrategy.no_watermarks(),
        source_name="KafkaMultiTopicSource",
    )

    deserialized = raw_stream.map(
        stage1_deserialize,
        output_type=Types.MAP(Types.STRING(), Types.STRING()),
    ).name("Stage1_Deserialize")

    validated = deserialized.filter(stage2_validate).name("Stage2_Validate")

    normalized = validated.map(stage3_normalize).name("Stage3_Normalize")

    enriched = normalized.map(stage4_enrich).name("Stage4_Enrich")

    stateful = enriched.map(stage5_stateful).name("Stage5_Stateful")

    stateful.map(
        lambda event: (stage6_graph_build(event), event)[1],
        output_type=Types.MAP(Types.STRING(), Types.STRING()),
    ).name("Stage6_GraphBuilder")

    logger.info("Pipeline plan:\n%s", env.get_execution_plan())


def run_pyflink_job() -> None:
    """
    Entry point for the PyFlink job when submitted to the Flink cluster.

    Creates the StreamExecutionEnvironment, configures checkpointing and
    parallelism, builds the pipeline, and submits the job. Blocks indefinitely
    until the job is cancelled or fails.
    """
    logger.info("Starting RDG PyFlink Pipeline Job")
    logger.info("Bootstrap servers: %s", KAFKA_BOOTSTRAP_SERVERS)
    logger.info("Topics: %s", ", ".join(TOPICS))
    logger.info("Parallelism: %d", FLINK_PARALLELISM)

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(FLINK_PARALLELISM)
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.enable_checkpointing(10_000)  # checkpoint every 10 seconds

    build_pipeline(env)

    env.execute("RDG-Graph-Ingestion-Pipeline")


def run_local_simulation() -> None:
    """
    Simulate the pipeline locally without PyFlink or Docker.

    Processes a set of sample events through all 6 stages and prints
    the resulting graph state after each event. Useful for testing
    pipeline logic without requiring the full Kafka/Flink stack.
    """
    logger.info("Running RDG Pipeline in local simulation mode")
    logger.info("(PyFlink not available - simulating stages directly)")

    sample_events_raw = [
        # User 1 watches The Dark Knight
        '{"userId":1,"movieId":20,"action":"WATCH","event_id":"evt-001","timestamp":1720000000.0,"source":"api"}',

        # User 1 pauses midway
        '{"userId":1,"movieId":20,"action":"PAUSE","position_seconds":2700,"event_id":"evt-002","timestamp":1720000060.0,"source":"api"}',

        # User 3 uses memberId alias (normalization test)
        '{"memberId":3,"movieId":21,"action":"WATCH","event_id":"evt-003","timestamp":1720000120.0,"source":"api"}',

        # User 1 resumes
        '{"userId":1,"movieId":20,"action":"RESUME","event_id":"evt-004","timestamp":1720000180.0,"source":"api"}',

        # User 5 likes Squid Game
        '{"userId":5,"movieId":2,"action":"LIKE","event_id":"evt-005","timestamp":1720000240.0,"source":"api"}',

        # User 3 rates Inception
        '{"userId":3,"movieId":21,"action":"RATE","rating":4.5,"event_id":"evt-006","timestamp":1720000300.0,"source":"api"}',

        # User 7 searches for Batman
        '{"userId":7,"movieId":null,"action":"SEARCH","query":"Batman","event_id":"evt-007","timestamp":1720000360.0,"source":"api"}',

        # INVALID - missing userId (should be rejected)
        '{"movieId":20,"action":"WATCH","event_id":"evt-bad-001","timestamp":1720000400.0,"source":"api"}',

        # INVALID - invalid movieId (should be rejected)
        '{"userId":1,"movieId":999,"action":"WATCH","event_id":"evt-bad-002","timestamp":1720000410.0,"source":"api"}',

        # User 10 watches Parasite
        '{"userId":10,"movieId":22,"action":"WATCH","event_id":"evt-010","timestamp":1720000420.0,"source":"api"}',

        # User 1 stops watching Dark Knight
        '{"userId":1,"movieId":20,"action":"STOP","watched_seconds":5400,"event_id":"evt-011","timestamp":1720000480.0,"source":"api"}',

        # User 10 searches for Korean thrillers
        '{"userId":10,"movieId":null,"action":"SEARCH","query":"Korean thriller","event_id":"evt-012","timestamp":1720000500.0,"source":"api"}',

        # User 5 rates Squid Game after liking it
        '{"userId":5,"movieId":2,"action":"RATE","rating":5.0,"event_id":"evt-013","timestamp":1720000560.0,"source":"api"}',

        # User 3 watches Parasite too
        '{"userId":3,"movieId":22,"action":"WATCH","event_id":"evt-014","timestamp":1720000620.0,"source":"api"}',
    ]

    logger.info("Processing %d sample events through 6-stage pipeline...\n", len(sample_events_raw))

    total_seen = 0
    total_processed = 0

    for raw in sample_events_raw:
        total_seen += 1
        logger.info("-" * 40)
        logger.info("Incoming Kafka message: %s", raw[:80] + ("..." if len(raw) > 80 else ""))

        event = stage1_deserialize(raw)
        if not event:
            logger.warning("Stage 1 FAILED: could not deserialize message")
            continue

        if not stage2_validate(event):
            logger.warning("Stage 2 REJECTED: invalid event (see validation log above)")
            continue

        event = stage3_normalize(event)
        event = stage4_enrich(event)
        event = stage5_stateful(event)
        stage6_graph_build(event)

        total_processed += 1
        time.sleep(0.3)

    print("\n" + "=" * 60)
    print("PIPELINE SUMMARY")
    print("=" * 60)
    print(f"  Events seen:       {total_seen}")
    print(f"  Events processed:  {total_processed}")
    print(f"  Events rejected:   {total_seen - total_processed}")
    print(f"\n  Validation stats:  {_validator.stats()}")
    print(f"  Graph stats:       {_graph_builder.stats()}")
    print("=" * 60)

    output_path = os.path.join(_PROJECT_DIR, "graph_output.json")
    try:
        with open(output_path, "w") as f:
            f.write(_graph_builder.to_json())
        logger.info("Final graph written to: %s", output_path)
    except Exception as exc:
        logger.warning("Could not write graph JSON: %s", exc)


if __name__ == "__main__":
    if PYFLINK_AVAILABLE:
        run_pyflink_job()
    else:
        run_local_simulation()
