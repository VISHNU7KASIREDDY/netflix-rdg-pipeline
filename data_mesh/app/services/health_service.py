"""
app/services/health_service.py
===============================
Health check service for the Data Mesh FastAPI endpoints.

GET /health returns:
    {
        "kafka_connected":   true | false,
        "neo4j_connected":   true | false,
        "consumer_running":  true | false,
        "status":            "healthy" | "degraded" | "unhealthy"
    }

Status semantics
----------------
healthy   — All three components are up.
degraded  — Consumer is running but one backing service is unreachable.
            (New messages can still be processed if in-flight, retries active.)
unhealthy — Consumer is not running.

Netflix equivalent
------------------
Netflix health checks implement the NetflixOSS HealthCheckHandler pattern:
each component registers a named health indicator, and the aggregated result
uses a threshold policy (e.g. "unhealthy if > 2 indicators fail").
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel

from app.consumer.graph_consumer import GraphConsumer
from app.writers.neo4j_writer import Neo4jWriter


class HealthStatus(BaseModel):
    """Response model for GET /health."""

    kafka_connected: bool
    neo4j_connected: bool
    consumer_running: bool
    status: Literal["healthy", "degraded", "unhealthy"]


class HealthService:
    """
    Aggregates health signals from all service components.

    Parameters
    ----------
    consumer:
        The running GraphConsumer instance.
    neo4j_writer:
        The Neo4jWriter instance (used to ping Neo4j).
    """

    def __init__(
        self,
        consumer: GraphConsumer,
        neo4j_writer: Neo4jWriter,
    ) -> None:
        self._consumer = consumer
        self._neo4j_writer = neo4j_writer

    async def get_health(self) -> HealthStatus:
        """
        Run all health checks concurrently and return the aggregated status.

        All checks are best-effort — they must not raise exceptions.
        """
        import asyncio

        kafka_ok, neo4j_ok = await asyncio.gather(
            self._consumer.health_check(),
            self._neo4j_writer.health_check(),
        )
        consumer_running = self._consumer.is_running

        if kafka_ok and neo4j_ok and consumer_running:
            status: Literal["healthy", "degraded", "unhealthy"] = "healthy"
        elif consumer_running:
            status = "degraded"
        else:
            status = "unhealthy"

        return HealthStatus(
            kafka_connected=kafka_ok,
            neo4j_connected=neo4j_ok,
            consumer_running=consumer_running,
            status=status,
        )
