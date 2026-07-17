"""
app/writers/neo4j_writer.py
============================
Neo4j concrete implementation of the Writer interface.

All Cypher queries use MERGE to guarantee idempotency — running the same
record twice produces the same graph state (no duplicate nodes or edges).

Cypher patterns
---------------
Node (label = dynamic, e.g. "User" or "Movie"):
    MERGE (n:<label> {id: $id})
    SET n += $properties

Edge (relationship = dynamic, e.g. "WATCHED"):
    MATCH (a {id: $from_id})
    MATCH (b {id: $to_id})
    MERGE (a)-[r:<relationship>]->(b)
    SET r += $properties

Why MERGE and not CREATE?
    CREATE always inserts → duplicates on retry.
    MERGE finds-or-creates → safe for at-least-once delivery semantics.

Thread safety / async
---------------------
neo4j.AsyncGraphDatabase.driver() returns a driver that manages an internal
async connection pool.  Each ``async_session()`` acquires a connection from
the pool and releases it on exit.  We never share sessions across coroutines.

Netflix equivalent
------------------
Netflix's KVDAL (Key-Value and DAL) layer abstracts Cassandra + in-memory
caches.  Their graph writes go through a similar upsert pattern where
existing data is merged, not overwritten.
"""

from __future__ import annotations

import time

import neo4j
from neo4j import AsyncGraphDatabase, AsyncDriver

from app.config.settings import Settings
from app.metrics.prometheus_metrics import neo4j_write_latency_seconds
from app.schemas.graph_record import EdgeRecord, NodeRecord
from app.utils.logging import get_logger
from app.writers.base import Writer

log = get_logger(__name__)

# ---------------------------------------------------------------------------
# Cypher query constants
# ---------------------------------------------------------------------------
# Dynamic label / relationship names in Cypher cannot be parameterised —
# they must be interpolated into the query string.  We validate the label
# and relationship fields in Pydantic models to prevent injection.
# Production note: Netflix uses an allow-list of known labels/relationships.

_MERGE_NODE_TEMPLATE = """\
MERGE (n:{label} {{id: $id}})
SET n += $properties
RETURN elementId(n) AS element_id
"""

_MERGE_EDGE_TEMPLATE = """\
MATCH (a {{id: $from_id}})
MATCH (b {{id: $to_id}})
MERGE (a)-[r:{relationship}]->(b)
SET r += $properties
RETURN elementId(r) AS element_id
"""


class Neo4jWriter(Writer):
    """
    Writes NodeRecord and EdgeRecord instances to Neo4j using MERGE.

    Lifecycle
    ---------
    1. ``connect()``    — called during FastAPI lifespan startup
    2. ``write_node()`` / ``write_edge()`` — called per Kafka message
    3. ``close()``      — called during FastAPI lifespan shutdown
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._driver: AsyncDriver | None = None

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def connect(self) -> None:
        """Initialise the async Neo4j driver and verify connectivity."""
        self._driver = AsyncGraphDatabase.driver(
            self._settings.neo4j_uri,
            auth=(self._settings.neo4j_user, self._settings.neo4j_password),
            max_connection_pool_size=self._settings.neo4j_max_connection_pool_size,
            connection_acquisition_timeout=self._settings.neo4j_connection_acquisition_timeout,
        )
        await self._driver.verify_connectivity()
        log.info(
            "neo4j_connected",
            uri=self._settings.neo4j_uri,
            database=self._settings.neo4j_database,
        )

    async def close(self) -> None:
        """Close the async driver and release all pooled connections."""
        if self._driver:
            await self._driver.close()
            self._driver = None
            log.info("neo4j_driver_closed")

    async def health_check(self) -> bool:
        """Return True if Neo4j is reachable and the driver is open."""
        if not self._driver:
            return False
        try:
            await self._driver.verify_connectivity()
            return True
        except Exception:  # noqa: BLE001
            return False

    # ── Write operations ──────────────────────────────────────────────────────

    async def write_node(self, record: NodeRecord) -> None:
        """
        MERGE a node into Neo4j.

        Cypher:
            MERGE (n:<label> {id: $id})
            SET n += $properties

        Parameters
        ----------
        record:
            A validated NodeRecord from the Kafka consumer.

        Raises
        ------
        neo4j.exceptions.Neo4jError:
            Any driver-level error — the retry manager will catch this.
        RuntimeError:
            If connect() was never called.
        """
        self._require_driver()
        query = _MERGE_NODE_TEMPLATE.format(label=record.label)
        params = {"id": record.id, "properties": record.properties}

        t0 = time.perf_counter()
        async with self._driver.async_session(  # type: ignore[union-attr]
            database=self._settings.neo4j_database
        ) as session:
            result = await session.run(query, params)
            summary = await result.consume()

        elapsed = time.perf_counter() - t0
        neo4j_write_latency_seconds.labels(operation="write_node").observe(elapsed)

        log.debug(
            "neo4j_node_merged",
            record_id=record.record_id,
            label=record.label,
            nodes_created=summary.counters.nodes_created,
            properties_set=summary.counters.properties_set,
            latency_ms=round(elapsed * 1000, 2),
        )

    async def write_edge(self, record: EdgeRecord) -> None:
        """
        MERGE a directed relationship into Neo4j.

        Cypher:
            MATCH (a {id: $from_id})
            MATCH (b {id: $to_id})
            MERGE (a)-[r:<relationship>]->(b)
            SET r += $properties

        Both MATCH clauses must resolve to exactly one node each.  If either
        node is missing the query returns zero rows — the relationship is not
        created and a warning is logged.  This prevents dangling edges when
        nodes arrive out of order.

        Parameters
        ----------
        record:
            A validated EdgeRecord from the Kafka consumer.

        Raises
        ------
        neo4j.exceptions.Neo4jError:
            Any driver-level error.
        RuntimeError:
            If connect() was never called.
        """
        self._require_driver()
        query = _MERGE_EDGE_TEMPLATE.format(relationship=record.relationship)
        params = {
            "from_id": record.from_id,
            "to_id": record.to,
            "properties": record.properties,
        }

        t0 = time.perf_counter()
        async with self._driver.async_session(  # type: ignore[union-attr]
            database=self._settings.neo4j_database
        ) as session:
            result = await session.run(query, params)
            summary = await result.consume()

        elapsed = time.perf_counter() - t0
        neo4j_write_latency_seconds.labels(operation="write_edge").observe(elapsed)

        if summary.counters.relationships_created == 0 and summary.counters.properties_set == 0:
            log.warning(
                "neo4j_edge_no_nodes_matched",
                record_id=record.record_id,
                from_id=record.from_id,
                to_id=record.to,
                relationship=record.relationship,
                hint="Source or destination node may not exist yet — check ordering.",
            )
        else:
            log.debug(
                "neo4j_edge_merged",
                record_id=record.record_id,
                relationship=record.relationship,
                relationships_created=summary.counters.relationships_created,
                properties_set=summary.counters.properties_set,
                latency_ms=round(elapsed * 1000, 2),
            )

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _require_driver(self) -> None:
        if not self._driver:
            raise RuntimeError(
                "Neo4jWriter.connect() must be called before writing. "
                "Ensure the FastAPI lifespan hook has executed."
            )
