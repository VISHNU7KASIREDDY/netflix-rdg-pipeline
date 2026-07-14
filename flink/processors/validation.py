from typing import Any

from utils.logger import get_logger
from models.movie import VALID_MOVIE_IDS
from models.user import VALID_USER_IDS

logger = get_logger(__name__)

VALID_ACTIONS            = {"WATCH", "PAUSE", "RESUME", "STOP", "LIKE", "RATE", "SEARCH"}
MOVIE_REQUIRED_ACTIONS   = {"WATCH", "PAUSE", "RESUME", "STOP", "LIKE", "RATE"}
RATING_REQUIRED_ACTIONS  = {"RATE"}
QUERY_REQUIRED_ACTIONS   = {"SEARCH"}


class EventValidator:
    """
    Validates incoming events before they proceed through the pipeline.

    Acts as a filter function — only valid events are passed downstream.
    Invalid events are logged and discarded. In production, rejected events
    would be forwarded to a dead-letter Kafka topic for review.
    """

    def __init__(self) -> None:
        self.total_seen    = 0
        self.total_valid   = 0
        self.total_invalid = 0

    def is_valid(self, event: dict) -> bool:
        """
        Returns True if the event should proceed, False to discard it.

        Validation rules (in priority order):
          1. Event must be a non-empty dict
          2. Must have at least one user identifier
          3. Action field must be present and recognized
          4. Movie events must have a valid movieId
          5. RATE events must have a valid rating (0.0-5.0)
          6. SEARCH events must have a non-empty query
        """
        self.total_seen += 1

        if not isinstance(event, dict) or not event:
            self._reject(event, "Event is not a valid dict")
            return False

        user_id = (
            event.get("userId") or
            event.get("memberId") or
            event.get("customerId")
        )
        if user_id is None:
            self._reject(event, "Missing user identifier (userId/memberId/customerId)")
            return False

        action = event.get("action", "").upper()
        if not action:
            self._reject(event, "Missing 'action' field")
            return False
        if action not in VALID_ACTIONS:
            self._reject(event, f"Unknown action: '{action}'")
            return False

        if action in MOVIE_REQUIRED_ACTIONS:
            movie_id = event.get("movieId")
            if movie_id is None:
                self._reject(event, f"Action '{action}' requires 'movieId'")
                return False
            if movie_id not in VALID_MOVIE_IDS:
                self._reject(event, f"movieId {movie_id} not in catalog (valid range: 1-100)")
                return False

        if action in RATING_REQUIRED_ACTIONS:
            rating = event.get("rating")
            if rating is None:
                self._reject(event, "RATE event missing 'rating' field")
                return False
            if not isinstance(rating, (int, float)) or not (0.0 <= rating <= 5.0):
                self._reject(event, f"Invalid rating: {rating} (must be 0.0-5.0)")
                return False

        if action in QUERY_REQUIRED_ACTIONS:
            query = event.get("query", "").strip()
            if not query:
                self._reject(event, "SEARCH event has empty 'query'")
                return False

        self.total_valid += 1
        logger.debug("Valid event | action=%s | userId=%s", action, user_id)
        return True

    def _reject(self, event: Any, reason: str) -> None:
        """Log rejection reason and update counters."""
        self.total_invalid += 1
        event_id = event.get("event_id", "unknown") if isinstance(event, dict) else "unknown"
        logger.warning(
            "Event REJECTED | reason=%-50s | event_id=%s | total_rejected=%d",
            reason,
            event_id,
            self.total_invalid,
        )

    def stats(self) -> dict:
        """Return validation statistics."""
        acceptance_rate = (
            (self.total_valid / self.total_seen * 100)
            if self.total_seen > 0 else 0.0
        )
        return {
            "total_seen":      self.total_seen,
            "total_valid":     self.total_valid,
            "total_invalid":   self.total_invalid,
            "acceptance_rate": f"{acceptance_rate:.1f}%",
        }
