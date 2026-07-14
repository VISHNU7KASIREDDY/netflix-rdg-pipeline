import json
import time
from threading import Lock
from typing import Any, Dict, Optional

from graph.models import Node, Edge, GraphSnapshot
from utils.logger import get_logger

logger = get_logger(__name__)


class GraphBuilder:
    """
    In-memory graph with full CRUD operations for nodes and edges.

    Converts streaming events into a continuously evolving graph:
      WATCH  -> User --WATCHED--> Movie, Movie --HAS_GENRE--> Genre
      LIKE   -> User --LIKED--> Movie
      RATE   -> User --RATED--> Movie  (with rating in edge properties)
      SEARCH -> User --SEARCHED--> Keyword
      PAUSE  -> Updates WATCHED edge with is_paused=True
      RESUME -> Updates WATCHED edge with is_paused=False
      STOP   -> Updates WATCHED edge with completed=True

    Thread safety:
        Uses a Lock to protect the _nodes and _edges dicts, since
        Flink operators may call this from multiple threads.
    """

    def __init__(self) -> None:
        self._nodes: Dict[str, Node] = {}
        self._edges: Dict[str, Edge] = {}
        self._lock = Lock()
        self.events_processed = 0
        logger.info("GraphBuilder initialized")

    def create_node(
        self,
        node_id: str,
        node_type: str,
        properties: Optional[Dict[str, Any]] = None,
    ) -> Node:
        """
        Create a new node or return existing (idempotent upsert).

        If a node with node_id already exists, it is returned unchanged.
        Use update_node() to modify properties of an existing node.

        Args:
            node_id:    Unique node identifier (e.g., "user_1", "movie_20")
            node_type:  Entity type ("User", "Movie", "Genre", "Keyword")
            properties: Optional metadata dict

        Returns:
            The Node object (existing or newly created)
        """
        with self._lock:
            if node_id in self._nodes:
                logger.debug("Node already exists, skipping create | id=%s", node_id)
                return self._nodes[node_id]

            node = Node(
                id=node_id,
                type=node_type,
                properties=properties or {},
            )
            self._nodes[node_id] = node
            logger.debug("Node created | id=%-20s | type=%s", node_id, node_type)
            return node

    def update_node(
        self,
        node_id: str,
        properties: Dict[str, Any],
    ) -> Optional[Node]:
        """
        Merge new properties into an existing node.

        Properties are merged (not replaced). Existing keys are updated,
        new keys are added.

        Returns:
            Updated Node, or None if node doesn't exist.
        """
        with self._lock:
            if node_id not in self._nodes:
                logger.warning("Cannot update non-existent node | id=%s", node_id)
                return None
            node = self._nodes[node_id]
            node.properties.update(properties)
            node.updated_at = time.time()
            return node

    def delete_node(self, node_id: str) -> bool:
        """
        Remove a node and all edges connected to it.

        Cascading deletion ensures graph consistency — dangling edges
        referencing a deleted node would corrupt graph traversals.

        Returns:
            True if node was deleted, False if it didn't exist.
        """
        with self._lock:
            if node_id not in self._nodes:
                return False

            edges_to_delete = [
                eid for eid, edge in self._edges.items()
                if edge.from_node == node_id or edge.to_node == node_id
            ]
            for eid in edges_to_delete:
                del self._edges[eid]

            del self._nodes[node_id]
            logger.info("Node deleted (+ %d edges) | id=%s", len(edges_to_delete), node_id)
            return True

    def create_edge(
        self,
        from_node: str,
        to_node: str,
        relationship: str,
        properties: Optional[Dict[str, Any]] = None,
    ) -> Edge:
        """
        Create a directed edge between two nodes (idempotent).

        If an edge with the same (from, relationship, to) already exists,
        its properties are updated rather than creating a duplicate.
        This allows WATCHED edges to be updated on re-watch and RATED
        edges to store the most recent rating.

        Edge ID convention: "{from_node}_{relationship}_{to_node}"

        Returns:
            The Edge object (existing updated, or newly created)
        """
        edge_id = f"{from_node}_{relationship}_{to_node}"

        with self._lock:
            if edge_id in self._edges:
                existing = self._edges[edge_id]
                if properties:
                    existing.properties.update(properties)
                existing.updated_at = time.time()
                logger.debug("Edge updated | %s --%s--> %s", from_node, relationship, to_node)
                return existing

            edge = Edge(
                id=edge_id,
                from_node=from_node,
                to_node=to_node,
                relationship=relationship,
                properties=properties or {},
            )
            self._edges[edge_id] = edge
            logger.debug("Edge created | %s --%s--> %s", from_node, relationship, to_node)
            return edge

    def update_edge(
        self,
        from_node: str,
        to_node: str,
        relationship: str,
        properties: Dict[str, Any],
    ) -> Optional[Edge]:
        """Update properties on an existing edge."""
        edge_id = f"{from_node}_{relationship}_{to_node}"
        with self._lock:
            if edge_id not in self._edges:
                logger.warning("Cannot update non-existent edge | id=%s", edge_id)
                return None
            edge = self._edges[edge_id]
            edge.properties.update(properties)
            edge.updated_at = time.time()
            return edge

    def delete_edge(
        self,
        from_node: str,
        to_node: str,
        relationship: str,
    ) -> bool:
        """Remove a specific edge."""
        edge_id = f"{from_node}_{relationship}_{to_node}"
        with self._lock:
            if edge_id in self._edges:
                del self._edges[edge_id]
                return True
            return False

    def process_event(self, event: dict) -> None:
        """
        Convert a fully processed event into graph nodes and edges.

        This is the main dispatch method. Based on the event action, it calls
        the appropriate graph construction logic, then prints the updated graph.

        Args:
            event: Fully enriched and stateful event dict from Stage 5
        """
        self.events_processed += 1
        action = event.get("action", "").upper()

        user_id  = event.get("userId")
        movie_id = event.get("movieId")
        timestamp = event.get("timestamp", time.time())

        user_node_id  = f"user_{user_id}"
        movie_node_id = f"movie_{movie_id}" if movie_id else None

        # Ensure the User node always exists
        self.create_node(
            node_id=user_node_id,
            node_type="User",
            properties={
                "userId":       user_id,
                "name":         event.get("user_name", f"User {user_id}"),
                "country":      event.get("user_country", "Unknown"),
                "subscription": event.get("user_subscription", "standard"),
            },
        )

        if action == "WATCH":
            self._handle_watch(event, user_node_id, movie_node_id, timestamp)
        elif action == "PAUSE":
            self._handle_pause(event, user_node_id, movie_node_id, timestamp)
        elif action == "RESUME":
            self._handle_resume(event, user_node_id, movie_node_id, timestamp)
        elif action == "STOP":
            self._handle_stop(event, user_node_id, movie_node_id, timestamp)
        elif action == "LIKE":
            self._handle_like(event, user_node_id, movie_node_id, timestamp)
        elif action == "RATE":
            self._handle_rate(event, user_node_id, movie_node_id, timestamp)
        elif action == "SEARCH":
            self._handle_search(event, user_node_id, timestamp)
        else:
            logger.warning("Unknown action type, cannot build graph | action=%s", action)
            return

        self.print_graph(trigger_event=event)

    def _ensure_movie_node(self, event: dict, movie_node_id: str) -> None:
        """Create or update the Movie node from enriched event data."""
        self.create_node(
            node_id=movie_node_id,
            node_type="Movie",
            properties={
                "movieId":  event.get("movieId"),
                "title":    event.get("title", "Unknown"),
                "genre":    event.get("genre", "Unknown"),
                "language": event.get("language", "Unknown"),
                "year":     event.get("year"),
            },
        )

    def _ensure_genre_node(self, genre: str) -> str:
        """Create a Genre node if it doesn't exist. Returns the genre node ID."""
        genre_node_id = f"genre_{genre.replace(' ', '_')}"
        self.create_node(
            node_id=genre_node_id,
            node_type="Genre",
            properties={"name": genre},
        )
        return genre_node_id

    def _handle_watch(self, event: dict, user_node_id: str, movie_node_id: str, ts: float) -> None:
        """WATCH event creates: User --WATCHED--> Movie, Movie --HAS_GENRE--> Genre"""
        self._ensure_movie_node(event, movie_node_id)

        self.create_edge(
            from_node=user_node_id,
            to_node=movie_node_id,
            relationship="WATCHED",
            properties={
                "timestamp":  ts,
                "session_id": event.get("_state", {}).get("session_id"),
                "language":   event.get("language"),
            },
        )

        genre = event.get("genre")
        if genre and genre != "Unknown":
            genre_node_id = self._ensure_genre_node(genre)
            self.create_edge(
                from_node=movie_node_id,
                to_node=genre_node_id,
                relationship="HAS_GENRE",
                properties={"timestamp": ts},
            )

    def _handle_pause(self, event: dict, user_node_id: str, movie_node_id: str, ts: float) -> None:
        """PAUSE updates the WATCHED edge with is_paused=True and current position."""
        if movie_node_id:
            self.update_edge(
                from_node=user_node_id,
                to_node=movie_node_id,
                relationship="WATCHED",
                properties={
                    "is_paused":        True,
                    "paused_at":        ts,
                    "position_seconds": event.get("position_seconds"),
                },
            )

    def _handle_resume(self, event: dict, user_node_id: str, movie_node_id: str, ts: float) -> None:
        """RESUME updates the WATCHED edge with is_paused=False."""
        if movie_node_id:
            self.update_edge(
                from_node=user_node_id,
                to_node=movie_node_id,
                relationship="WATCHED",
                properties={
                    "is_paused":  False,
                    "resumed_at": ts,
                },
            )

    def _handle_stop(self, event: dict, user_node_id: str, movie_node_id: str, ts: float) -> None:
        """STOP updates the WATCHED edge with completion metadata."""
        if movie_node_id:
            self.update_edge(
                from_node=user_node_id,
                to_node=movie_node_id,
                relationship="WATCHED",
                properties={
                    "stopped_at":      ts,
                    "watched_seconds": event.get("watched_seconds"),
                    "completed":       True,
                },
            )

    def _handle_like(self, event: dict, user_node_id: str, movie_node_id: str, ts: float) -> None:
        """LIKE creates: User --LIKED--> Movie"""
        self._ensure_movie_node(event, movie_node_id)
        self.create_edge(
            from_node=user_node_id,
            to_node=movie_node_id,
            relationship="LIKED",
            properties={"timestamp": ts},
        )

    def _handle_rate(self, event: dict, user_node_id: str, movie_node_id: str, ts: float) -> None:
        """RATE creates: User --RATED--> Movie (with rating property)"""
        self._ensure_movie_node(event, movie_node_id)
        self.create_edge(
            from_node=user_node_id,
            to_node=movie_node_id,
            relationship="RATED",
            properties={
                "rating":    event.get("rating"),
                "timestamp": ts,
            },
        )

    def _handle_search(self, event: dict, user_node_id: str, ts: float) -> None:
        """SEARCH creates: User --SEARCHED--> Keyword"""
        query = event.get("query", "").strip().lower()
        if not query:
            return

        keyword_id = f"keyword_{query.replace(' ', '_')[:30]}"
        self.create_node(
            node_id=keyword_id,
            node_type="Keyword",
            properties={"text": query},
        )

        self.create_edge(
            from_node=user_node_id,
            to_node=keyword_id,
            relationship="SEARCHED",
            properties={"timestamp": ts, "query": query},
        )

    def print_graph(self, trigger_event: Optional[dict] = None) -> None:
        """
        Print the current graph state to console after each event.

        Nodes are grouped by type (User, Movie, Genre, Keyword) and edges
        are listed with their relationship type and key properties.
        """
        with self._lock:
            nodes = dict(self._nodes)
            edges = dict(self._edges)

        action  = trigger_event.get("action", "?") if trigger_event else "?"
        user_id = trigger_event.get("userId", "?") if trigger_event else "?"

        CYAN    = "\033[36m"
        GREEN   = "\033[32m"
        YELLOW  = "\033[33m"
        BLUE    = "\033[34m"
        MAGENTA = "\033[35m"
        BOLD    = "\033[1m"
        RESET   = "\033[0m"

        separator = f"{CYAN}{'=' * 60}{RESET}"

        print(f"\n{separator}")
        print(f"{BOLD}{CYAN}  GRAPH STATE{RESET}  "
              f"{YELLOW}[Event #{self.events_processed}: {action} | userId={user_id}]{RESET}")
        print(separator)

        print(f"\n{BOLD}{GREEN}  NODES ({len(nodes)} total){RESET}")
        print(f"  {'-' * 55}")

        nodes_by_type: Dict[str, list] = {}
        for node in nodes.values():
            nodes_by_type.setdefault(node.type, []).append(node)

        for node_type, type_nodes in sorted(nodes_by_type.items()):
            type_color = {
                "User":    BLUE,
                "Movie":   MAGENTA,
                "Genre":   GREEN,
                "Keyword": YELLOW,
            }.get(node_type, RESET)

            for node in type_nodes:
                props = node.properties
                if node.type == "User":
                    detail = f"{props.get('name', '')} | {props.get('country', '')} | {props.get('subscription','')}"
                elif node.type == "Movie":
                    detail = f"{props.get('title', '')} | {props.get('genre', '')} | {props.get('language', '')}"
                elif node.type == "Genre":
                    detail = props.get("name", "")
                elif node.type == "Keyword":
                    detail = f'"{props.get("text", "")}"'
                else:
                    detail = str(props)[:50]

                print(f"  {type_color}[{node.type:8}]{RESET}  {BOLD}{node.id:<25}{RESET}  {detail}")

        print(f"\n{BOLD}{YELLOW}  EDGES ({len(edges)} total){RESET}")
        print(f"  {'-' * 55}")

        for edge in edges.values():
            props_summary = ""
            if edge.relationship == "RATED":
                props_summary = f"  rating={edge.properties.get('rating')}"
            elif edge.relationship == "WATCHED" and edge.properties.get("is_paused"):
                props_summary = "  [paused]"
            elif edge.relationship == "WATCHED" and edge.properties.get("completed"):
                props_summary = "  [completed]"
            elif edge.relationship == "SEARCHED":
                props_summary = f"  query=\"{edge.properties.get('query', '')}\""

            print(
                f"  {BLUE}{edge.from_node:<20}{RESET}  "
                f"--{YELLOW}{edge.relationship:<12}{RESET}-->  "
                f"{MAGENTA}{edge.to_node:<25}{RESET}"
                f"{GREEN}{props_summary}{RESET}"
            )

        print(f"\n{separator}\n")

    def snapshot(self) -> GraphSnapshot:
        """Take a point-in-time snapshot of the entire graph."""
        with self._lock:
            return GraphSnapshot(
                nodes={nid: n.to_dict() for nid, n in self._nodes.items()},
                edges={eid: e.to_dict() for eid, e in self._edges.items()},
                node_count=len(self._nodes),
                edge_count=len(self._edges),
                snapshot_time=time.time(),
            )

    def to_json(self, indent: int = 2) -> str:
        """Serialize the entire graph to a JSON string."""
        return json.dumps(self.snapshot().to_dict(), indent=indent, default=str)

    def stats(self) -> dict:
        """Return graph statistics."""
        with self._lock:
            node_types = {}
            for n in self._nodes.values():
                node_types[n.type] = node_types.get(n.type, 0) + 1
            edge_types = {}
            for e in self._edges.values():
                edge_types[e.relationship] = edge_types.get(e.relationship, 0) + 1

        return {
            "total_nodes":      len(self._nodes),
            "total_edges":      len(self._edges),
            "events_processed": self.events_processed,
            "nodes_by_type":    node_types,
            "edges_by_type":    edge_types,
        }
