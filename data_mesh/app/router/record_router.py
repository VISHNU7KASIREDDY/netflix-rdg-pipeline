"""
app/router/record_router.py
============================
Routing layer that maps GraphRecord types to the correct Writer methods.

Design goals
------------
• The consumer calls ``router.route(record)`` — it never imports Neo4jWriter.
• The router calls ``writer.write_node()`` or ``writer.write_edge()`` —
  it never knows about Kafka, retries, or DLQ.
• Adding a new destination is one line: add a key to the writers dict.

Routing table (current)
------------------------
    "NODE"  → Neo4jWriter.write_node()
    "EDGE"  → Neo4jWriter.write_edge()

Future routing (no consumer / router changes needed)
-----------------------------------------------------
    "NODE"  → [Neo4jWriter, ElasticWriter]     (fan-out)
    "EDGE"  → [Neo4jWriter, JanusGraphWriter]  (fan-out)

or topic-based routing:
    label == "Movie" → IcebergWriter
    label == "User"  → Neo4jWriter + ElasticWriter

Netflix equivalent
------------------
Netflix's Data Mesh routing is driven by a configuration DSL loaded from
their internal config service.  Routes are updated at runtime without
redeploying the service.  Our dict-based approach achieves the same
loose-coupling principle at a smaller scale.
"""

from __future__ import annotations

from app.schemas.graph_record import EdgeRecord, GraphRecord, NodeRecord
from app.utils.logging import get_logger
from app.writers.base import Writer

log = get_logger(__name__)


class RecordRouter:
    """
    Routes a validated GraphRecord to the appropriate Writer method.

    Parameters
    ----------
    writers:
        A mapping from record type string to Writer instance.
        Example: ``{"NODE": neo4j_writer, "EDGE": neo4j_writer}``

        In a future fan-out scenario each key could map to a *list* of
        writers; the route() method would await all of them concurrently.

    Usage
    -----
        router = RecordRouter(writers={"NODE": neo4j_writer, "EDGE": neo4j_writer})
        await router.route(record)
    """

    def __init__(self, writers: dict[str, Writer]) -> None:
        if not writers:
            raise ValueError("RecordRouter requires at least one writer.")
        self._writers = writers
        log.info(
            "record_router_initialized",
            destinations=list(writers.keys()),
        )

    async def route(self, record: GraphRecord) -> None:
        """
        Dispatch ``record`` to the correct writer method.

        Parameters
        ----------
        record:
            A validated GraphRecord (NodeRecord or EdgeRecord).

        Raises
        ------
        KeyError:
            If ``record.type`` has no registered writer.
            This should never happen in production — all valid record types
            must have a corresponding entry in the writers dict.
        Exception:
            Propagates any exception from the writer up to the consumer,
            which passes it to the retry manager.
        """
        writer = self._writers.get(record.type)
        if writer is None:
            raise KeyError(
                f"No writer registered for record type '{record.type}'. "
                f"Registered types: {list(self._writers.keys())}"
            )

        log.debug(
            "routing_record",
            record_type=record.type,
            record_id=record.record_id,
            writer=type(writer).__name__,
        )

        if isinstance(record, NodeRecord):
            await writer.write_node(record)
        elif isinstance(record, EdgeRecord):
            await writer.write_edge(record)
        else:
            # Exhaustive check — Pydantic discriminated union ensures this
            # branch is unreachable, but we guard it explicitly.
            raise TypeError(
                f"Unhandled record subtype: {type(record).__name__}. "
                "Update RecordRouter.route() to handle new record types."
            )
