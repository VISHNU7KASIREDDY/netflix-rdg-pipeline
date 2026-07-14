import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any

from utils.logger import get_logger

logger = get_logger(__name__)


@dataclass
class UserSession:
    """
    Current streaming session state for a single user.

    Tracks what the user is currently watching, whether playback is paused,
    and cumulative watch time across all sessions.
    """
    user_id:             int
    current_movie:       Optional[int]   = None
    current_genre:       Optional[str]   = None
    session_id:          Optional[str]   = None
    session_start:       Optional[float] = None
    is_paused:           bool            = False
    device:              str             = "web"
    total_watch_seconds: int             = 0


@dataclass
class UserHistory:
    """
    Long-term watch history for a user.

    Tracks all movies watched, liked, rated, and recent search queries.
    """
    watched_movies: Dict[int, dict] = field(default_factory=dict)
    liked_movies:   Dict[int, float] = field(default_factory=dict)
    rated_movies:   Dict[int, float] = field(default_factory=dict)
    searches:       List[str]        = field(default_factory=list)


class UserStateManager:
    """
    Manages per-user session and history state across streaming events.

    In a real PyFlink deployment, this would be implemented as a KeyedProcessFunction
    with ValueState and MapState backed by RocksDB. Here we simulate it with in-memory
    dicts keyed by userId.

    The Flink equivalent pattern:
        class StatefulProcessor(KeyedProcessFunction):
            def open(self, ctx):
                self.session_state = self.get_runtime_context().get_state(
                    ValueStateDescriptor("session", Types.PICKLED_BYTE_ARRAY())
                )
            def process_element(self, event, ctx):
                session = self.session_state.value() or UserSession(event["userId"])
                # ... update session ...
                self.session_state.update(session)

    In PyFlink, use as: stream.map(UserStateManager().process)
    """

    def __init__(self) -> None:
        self._sessions:  Dict[int, UserSession] = {}
        self._histories: Dict[int, UserHistory] = {}
        self.total_events_processed = 0
        logger.info("UserStateManager initialized")

    def _get_or_create_session(self, user_id: int) -> UserSession:
        """Get existing session state for a user, or initialize new state."""
        if user_id not in self._sessions:
            self._sessions[user_id] = UserSession(user_id=user_id)
            logger.debug("New session state created | userId=%d", user_id)
        return self._sessions[user_id]

    def _get_or_create_history(self, user_id: int) -> UserHistory:
        """Get or initialize watch history state for a user."""
        if user_id not in self._histories:
            self._histories[user_id] = UserHistory()
        return self._histories[user_id]

    def process(self, event: dict) -> dict:
        """
        Process an enriched event and update user state.

        Reads the current state for this user, updates it based on the action,
        and attaches a state snapshot to the event for use by downstream stages.
        """
        self.total_events_processed += 1

        user_id = event.get("userId")
        if user_id is None:
            logger.warning("StatefulProcessor received event without userId, skipping state update")
            return event

        action    = event.get("action", "").upper()
        movie_id  = event.get("movieId")
        timestamp = event.get("timestamp", time.time())

        session = self._get_or_create_session(user_id)
        history = self._get_or_create_history(user_id)

        if action == "WATCH":
            session.current_movie  = movie_id
            session.current_genre  = event.get("genre")
            session.session_start  = timestamp
            session.is_paused      = False
            session.device         = event.get("device", "web")
            import uuid
            session.session_id     = str(uuid.uuid4())[:8]

            if movie_id not in history.watched_movies:
                history.watched_movies[movie_id] = {"count": 0, "last_watched": 0, "total_seconds": 0}
            history.watched_movies[movie_id]["count"] += 1
            history.watched_movies[movie_id]["last_watched"] = timestamp
            logger.debug("State: WATCH | userId=%d | movieId=%d | session=%s",
                         user_id, movie_id, session.session_id)

        elif action == "PAUSE":
            session.is_paused = True
            position = event.get("position_seconds", 0)
            logger.debug("State: PAUSE | userId=%d | position=%ds", user_id, position)

        elif action == "RESUME":
            session.is_paused = False
            logger.debug("State: RESUME | userId=%d", user_id)

        elif action == "STOP":
            watched_secs = event.get("watched_seconds", 0)
            session.total_watch_seconds += watched_secs
            if movie_id and movie_id in history.watched_movies:
                history.watched_movies[movie_id]["total_seconds"] += watched_secs
            session.current_movie = None
            session.is_paused     = False
            session.session_id    = None
            logger.debug("State: STOP | userId=%d | watched=%ds", user_id, watched_secs)

        elif action == "LIKE":
            history.liked_movies[movie_id] = timestamp
            logger.debug("State: LIKE | userId=%d | movieId=%d", user_id, movie_id)

        elif action == "RATE":
            rating = event.get("rating")
            if rating is not None:
                history.rated_movies[movie_id] = rating
            logger.debug("State: RATE | userId=%d | movieId=%d | rating=%s",
                         user_id, movie_id, rating)

        elif action == "SEARCH":
            query = event.get("query", "")
            if query:
                history.searches.append(query)
                history.searches = history.searches[-50:]
            logger.debug("State: SEARCH | userId=%d | query='%s'", user_id, query)

        self._sessions[user_id]  = session
        self._histories[user_id] = history

        event_with_state = dict(event)
        event_with_state["_state"] = {
            "current_movie":        session.current_movie,
            "current_genre":        session.current_genre,
            "session_id":           session.session_id,
            "is_paused":            session.is_paused,
            "total_watch_seconds":  session.total_watch_seconds,
            "movies_watched_count": len(history.watched_movies),
            "movies_liked_count":   len(history.liked_movies),
            "total_searches":       len(history.searches),
        }

        return event_with_state

    def get_user_snapshot(self, user_id: int) -> dict:
        """Return a full state snapshot for debugging or monitoring."""
        session = self._sessions.get(user_id)
        history = self._histories.get(user_id)
        return {
            "userId":          user_id,
            "session":         session.__dict__ if session else {},
            "watched_movies":  history.watched_movies if history else {},
            "liked_movies":    history.liked_movies if history else {},
            "rated_movies":    history.rated_movies if history else {},
            "recent_searches": history.searches[-10:] if history else [],
        }
