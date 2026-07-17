"""
app/writers/base.py
===================
Abstract Writer interface — the contract every storage backend must satisfy.

Design principle
----------------
The consumer and router never import a concrete writer class.  They depend
only on this abstract interface.  Adding a new destination (ElasticWriter,
IcebergWriter, JanusGraphWriter) means:

    1. Create a new class that inherits Writer.
    2. Register it in the router's writers dict.
    3. Done — zero changes to consumer or router code.

This is the Dependency Inversion Principle (DIP) from SOLID: high-level
modules (consumer, router) depend on abstractions, not on concretions.

Netflix equivalent
------------------
Netflix's Data Mesh has a "sink plugin" system where each destination
implements a common SinkPlugin interface.  New sinks are loaded dynamically
from a plugin registry without redeploying the core service.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from app.schemas.graph_record import EdgeRecord, NodeRecord


class Writer(ABC):
    """
    Abstract base class for all graph record destinations.

    Every concrete writer must implement:
        write_node(record)  — persist a NodeRecord
        write_edge(record)  — persist an EdgeRecord
        close()             — release connections / resources on shutdown
        health_check()      — return True if the destination is reachable
    """

    # ── Required implementations ──────────────────────────────────────────────

    @abstractmethod
    async def write_node(self, record: NodeRecord) -> None:
        """
        Persist a graph node to the destination.

        Must be idempotent — calling with the same record twice must not
        create duplicate data (e.g., use MERGE, upsert, or equivalent).

        Raises:
            Exception: Any exception from the underlying driver; the retry
                       manager will catch it and decide whether to retry.
        """

    @abstractmethod
    async def write_edge(self, record: EdgeRecord) -> None:
        """
        Persist a directed relationship between two nodes.

        Must be idempotent — duplicate edges must not be created.

        Raises:
            Exception: Any exception from the underlying driver.
        """

    @abstractmethod
    async def close(self) -> None:
        """
        Release all resources held by this writer.

        Called during application shutdown (FastAPI lifespan teardown).
        Must be safe to call multiple times.
        """

    @abstractmethod
    async def health_check(self) -> bool:
        """
        Return True if the destination is reachable and accepting writes.

        Called by GET /health. Must not raise — return False on any error.
        """

    # ── Optional hook ─────────────────────────────────────────────────────────

    async def connect(self) -> None:
        """
        Optional: establish a connection / warm the pool.

        Called during application startup (FastAPI lifespan setup).
        Default implementation is a no-op; override if needed.
        """
