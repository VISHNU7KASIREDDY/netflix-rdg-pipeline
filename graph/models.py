from dataclasses import dataclass, field
from typing import Any, Dict, Optional


@dataclass
class Node:
    """
    Represents a vertex (entity) in the graph.

    Attributes:
        id:         Globally unique string identifier.
                    Convention: "{type_lower}_{natural_key}"
                    Examples: "user_1", "movie_20", "genre_Action", "keyword_batman"
        type:       Entity type label. One of: User | Movie | Genre | Keyword
        properties: Arbitrary metadata dictionary.
        created_at: Unix timestamp when this node was first created.
        updated_at: Unix timestamp of last property update.
    """
    id:          str
    type:        str
    properties:  Dict[str, Any] = field(default_factory=dict)
    created_at:  float          = field(default_factory=__import__("time").time)
    updated_at:  float          = field(default_factory=__import__("time").time)

    def to_dict(self) -> dict:
        """Serialize node to a JSON-compatible dict."""
        return {
            "id":         self.id,
            "type":       self.type,
            "properties": self.properties,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    def __repr__(self) -> str:
        props_preview = ", ".join(
            f"{k}={v!r}" for k, v in list(self.properties.items())[:3]
        )
        return f"Node({self.id!r}, type={self.type!r}, props={{{props_preview}}})"


@dataclass
class Edge:
    """
    Represents a directed relationship between two nodes.

    Attributes:
        id:            Unique edge identifier.
                       Convention: "{from_node}_{relationship}_{to_node}"
                       Example: "user_1_WATCHED_movie_20"
        from_node:     ID of the source node.
        to_node:       ID of the target node.
        relationship:  Relationship type. Examples: WATCHED | LIKED | RATED | SEARCHED | HAS_GENRE
        properties:    Arbitrary metadata dictionary.
        created_at:    When this edge was first added to the graph.
        updated_at:    When this edge was last updated.
    """
    id:           str
    from_node:    str
    to_node:      str
    relationship: str
    properties:   Dict[str, Any] = field(default_factory=dict)
    created_at:   float          = field(default_factory=__import__("time").time)
    updated_at:   float          = field(default_factory=__import__("time").time)

    def to_dict(self) -> dict:
        """Serialize edge to a JSON-compatible dict."""
        return {
            "id":           self.id,
            "from":         self.from_node,
            "to":           self.to_node,
            "relationship": self.relationship,
            "properties":   self.properties,
            "created_at":   self.created_at,
            "updated_at":   self.updated_at,
        }

    def __repr__(self) -> str:
        return f"Edge({self.from_node!r} --{self.relationship}--> {self.to_node!r})"


@dataclass
class GraphSnapshot:
    """A point-in-time snapshot of the entire graph used for serialization."""
    nodes: Dict[str, dict]
    edges: Dict[str, dict]
    node_count: int
    edge_count: int
    snapshot_time: float

    def to_dict(self) -> dict:
        return {
            "node_count":    self.node_count,
            "edge_count":    self.edge_count,
            "snapshot_time": self.snapshot_time,
            "nodes":         list(self.nodes.values()),
            "edges":         list(self.edges.values()),
        }
