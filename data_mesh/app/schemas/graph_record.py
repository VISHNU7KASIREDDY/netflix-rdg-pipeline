"""
app/schemas/graph_record.py
===========================
Pydantic v2 models for the graph records produced by PyFlink.

PyFlink's Graph Builder (Stage 6) emits two record shapes:

    NODE  — a graph vertex (User, Movie, Genre, Keyword, …)
    EDGE  — a directed relationship between two nodes

We use a Pydantic discriminated union so the parser branches on the
``type`` field at zero runtime cost, with full IDE auto-complete support.

Netflix equivalent
------------------
Netflix defines graph record schemas in Avro (registered in Confluent Schema
Registry) so that producers and consumers are always schema-compatible.  We
use Pydantic here for the same goal: a single source of truth for the schema
that validates at the boundary between PyFlink output and Data Mesh input.

Example payloads (from Kafka topic ``graph-records``)
-----------------------------------------------------
Node:
    {
        "type": "NODE",
        "label": "User",
        "id": "123",
        "properties": {"country": "India", "plan": "Premium"}
    }

Edge:
    {
        "type": "EDGE",
        "relationship": "WATCHED",
        "from": "123",
        "to": "456",
        "properties": {"timestamp": 1712000000}
    }
"""

from __future__ import annotations

from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, Field, field_validator, model_validator


class NodeRecord(BaseModel):
    """
    Represents a graph vertex.

    Required fields: type, label, id
    Optional:        properties (defaults to empty dict)
    """

    type: Literal["NODE"]

    label: str = Field(
        ...,
        min_length=1,
        description=(
            "The Neo4j node label, e.g. 'User', 'Movie', 'Genre'. "
            "Maps directly to the Cypher label in MERGE statements."
        ),
    )
    id: str = Field(
        ...,
        min_length=1,
        description=(
            "Globally unique identifier for this node. "
            "Used as the MERGE key in Neo4j: MERGE (n:Label {id: $id})."
        ),
    )
    properties: dict[str, Any] = Field(
        default_factory=dict,
        description="Arbitrary key-value properties to SET on the node after MERGE.",
    )

    @field_validator("label")
    @classmethod
    def _strip_label(cls, v: str) -> str:
        return v.strip()

    @field_validator("id")
    @classmethod
    def _strip_id(cls, v: str) -> str:
        return v.strip()

    @property
    def record_id(self) -> str:
        """Stable identifier used in logging and metrics labels."""
        return f"{self.label}:{self.id}"


class EdgeRecord(BaseModel):
    """
    Represents a directed relationship between two nodes.

    Required fields: type, relationship, from, to
    Optional:        properties (defaults to empty dict)

    Note: ``from`` is a Python reserved keyword, so internally we store it as
    ``from_id`` and use ``alias='from'`` for JSON serialisation.
    """

    type: Literal["EDGE"]

    relationship: str = Field(
        ...,
        min_length=1,
        description=(
            "Neo4j relationship type, e.g. 'WATCHED', 'LIKED', 'RATED'. "
            "Maps to: MERGE (a)-[r:RELATIONSHIP]->(b)."
        ),
    )
    from_id: str = Field(
        ...,
        alias="from",
        min_length=1,
        description="ID of the source node.",
    )
    to: str = Field(
        ...,
        min_length=1,
        description="ID of the destination node.",
    )
    properties: dict[str, Any] = Field(
        default_factory=dict,
        description="Arbitrary key-value properties to SET on the relationship after MERGE.",
    )

    model_config = {"populate_by_name": True}

    @field_validator("relationship")
    @classmethod
    def _upper_relationship(cls, v: str) -> str:
        """Normalise relationship type to SCREAMING_SNAKE_CASE."""
        return v.strip().upper()

    @field_validator("from_id", "to", mode="before")
    @classmethod
    def _strip_ids(cls, v: Any) -> Any:
        if isinstance(v, str):
            return v.strip()
        return v

    @model_validator(mode="after")
    def _no_self_loop(self) -> "EdgeRecord":
        if self.from_id == self.to:
            raise ValueError(
                f"Self-loop detected: from_id and to are both '{self.from_id}'. "
                "Graph edges must connect two distinct nodes."
            )
        return self

    @property
    def record_id(self) -> str:
        """Stable identifier used in logging and metrics labels."""
        return f"{self.from_id}-[{self.relationship}]->{self.to}"


# ── Discriminated union ───────────────────────────────────────────────────────
#
# Pydantic v2 discriminated unions resolve the correct model at parse time
# by inspecting the 'type' field *before* running any other validation.
# This is O(1) — no isinstance() checks at runtime.

GraphRecord = Annotated[
    Union[NodeRecord, EdgeRecord],
    Field(discriminator="type"),
]
