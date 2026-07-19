"""
app/main.py
============
FastAPI application entry point for the Netflix RDG Data Mesh service.

Startup sequence (lifespan)
-----------------------------
1. Configure structlog logging.
2. Connect Neo4jWriter (warms the async driver pool + verifies connectivity).
3. Start AIOKafkaProducer (shared by DLQ and invalid publishers).
4. Build the dependency graph: writer → router → publishers → consumer.
5. Launch the GraphConsumer background task.

Shutdown sequence (lifespan)
------------------------------
1. Signal consumer to stop; wait up to 10s for in-flight message.
2. Close AIOKafkaProducer.
3. Close Neo4jWriter (drains the connection pool).

Endpoints
---------
GET /health   — Aggregated health status (Kafka + Neo4j + consumer).
GET /metrics  — Prometheus metrics in text exposition format.
GET /         — Service info / API doc links.

Netflix equivalent
------------------
Netflix services run as Kubernetes Deployments with readinessProbe pointed
at /health.  If /health returns non-2xx the pod is removed from the load
balancer.  /metrics is scraped by a Prometheus sidecar every 15 seconds.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncGenerator

from aiokafka import AIOKafkaProducer
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse, JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.config.settings import get_settings
from app.consumer.graph_consumer import GraphConsumer
from app.dlq.dlq_publisher import DLQPublisher, InvalidPublisher
from app.router.record_router import RecordRouter
from app.services.health_service import HealthService
from app.utils.logging import configure_logging, get_logger
from app.writers.neo4j_writer import Neo4jWriter

log = get_logger(__name__)

# ── Module-level references (populated during lifespan) ───────────────────────
_consumer: GraphConsumer | None = None
_health_service: HealthService | None = None
_producer: AIOKafkaProducer | None = None
_neo4j_writer: Neo4jWriter | None = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """
    FastAPI lifespan context manager.

    Everything before ``yield`` runs at startup.
    Everything after ``yield`` runs at shutdown.
    """
    global _consumer, _health_service, _producer, _neo4j_writer

    settings = get_settings()

    # ── 1. Logging ────────────────────────────────────────────────────────────
    configure_logging(
        log_level=settings.log_level,
        log_format=settings.log_format,
    )
    log.info(
        "data_mesh_starting",
        service=settings.data_mesh_api_title,
        version=settings.data_mesh_api_version,
    )

    # ── 2. Neo4j Writer ───────────────────────────────────────────────────────
    _neo4j_writer = Neo4jWriter(settings)
    await _neo4j_writer.connect()

    # ── 3. Kafka Producer (shared by DLQ + invalid publishers) ───────────────
    _producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=None,   # we send raw bytes
    )
    await _producer.start()
    log.info("kafka_producer_started")

    # ── 4. Build the dependency graph ─────────────────────────────────────────
    dlq_publisher = DLQPublisher(
        producer=_producer,
        dlq_topic=settings.kafka_dlq_topic,
    )
    invalid_publisher = InvalidPublisher(
        producer=_producer,
        invalid_topic=settings.kafka_invalid_topic,
    )
    router = RecordRouter(
        writers={
            "NODE": _neo4j_writer,
            "EDGE": _neo4j_writer,
            # Future: "NODE": elastic_writer, "EDGE": janus_writer
        }
    )

    # ── 5. Consumer ───────────────────────────────────────────────────────────
    _consumer = GraphConsumer(
        settings=settings,
        router=router,
        dlq_publisher=dlq_publisher,
        invalid_publisher=invalid_publisher,
    )
    await _consumer.start()

    # ── 6. Health service ─────────────────────────────────────────────────────
    _health_service = HealthService(
        consumer=_consumer,
        neo4j_writer=_neo4j_writer,
    )

    log.info("data_mesh_ready")

    # ── Serve ─────────────────────────────────────────────────────────────────
    yield

    # ── Shutdown ──────────────────────────────────────────────────────────────
    log.info("data_mesh_shutting_down")

    if _consumer:
        await _consumer.stop()

    if _producer:
        await _producer.stop()
        log.info("kafka_producer_stopped")

    if _neo4j_writer:
        await _neo4j_writer.close()

    log.info("data_mesh_stopped")


# ── FastAPI application ───────────────────────────────────────────────────────

settings = get_settings()

app = FastAPI(
    title=settings.data_mesh_api_title,
    version=settings.data_mesh_api_version,
    description=(
        "Netflix RDG Data Mesh — Part 2 of the Real-Time Distributed Graph pipeline. "
        "Consumes processed graph records from Kafka, validates them, routes them to "
        "Neo4j via MERGE, retries on failure, and publishes unrecoverable messages to "
        "the Dead Letter Queue."
    ),
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)


# ── Endpoints ─────────────────────────────────────────────────────────────────

@app.get(
    "/",
    summary="Service info",
    tags=["Meta"],
)
async def root() -> JSONResponse:
    """Return basic service information and links to documentation."""
    return JSONResponse({
        "service":  settings.data_mesh_api_title,
        "version":  settings.data_mesh_api_version,
        "docs":     "/docs",
        "health":   "/health",
        "metrics":  "/metrics",
        "status":   "running",
    })


@app.get(
    "/health",
    summary="Health check",
    tags=["Observability"],
    response_model=None,
)
async def health() -> JSONResponse:
    """
    Aggregate health status for Kafka, Neo4j, and the consumer loop.

    Returns HTTP 200 when healthy or degraded, HTTP 503 when unhealthy.
    Kubernetes readinessProbe should point at this endpoint.
    """
    if _health_service is None:
        return JSONResponse(
            {"status": "starting", "message": "Service is still initializing."},
            status_code=503,
        )

    status = await _health_service.get_health()
    http_code = 200 if status.status != "unhealthy" else 503
    return JSONResponse(status.model_dump(), status_code=http_code)


@app.get(
    "/metrics",
    summary="Prometheus metrics",
    tags=["Observability"],
    response_class=PlainTextResponse,
)
async def metrics() -> PlainTextResponse:
    """
    Expose all Prometheus metrics in text exposition format.

    Scraped by Prometheus every 15 seconds (configurable).
    Netflix uses Atlas for metrics, but the Prometheus format is the
    de-facto standard for the open-source ecosystem.
    """
    return PlainTextResponse(
        content=generate_latest().decode("utf-8"),
        media_type=CONTENT_TYPE_LATEST,
    )
