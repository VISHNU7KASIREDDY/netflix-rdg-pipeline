import re
from typing import Any

from utils.logger import get_logger

logger = get_logger(__name__)

# Maps variant field names to canonical field names.
# Handles different API versions and client conventions.
USER_ID_ALIASES: dict[str, str] = {
    "memberId":   "userId",
    "customerId": "userId",
    "user_id":    "userId",
    "member_id":  "userId",
    "uid":        "userId",
}

MOVIE_ID_ALIASES: dict[str, str] = {
    "contentId":  "movieId",
    "itemId":     "movieId",
    "movie_id":   "movieId",
    "content_id": "movieId",
}

ACTION_NORMALIZATIONS: dict[str, str] = {
    "watch":    "WATCH",
    "play":     "WATCH",
    "viewed":   "WATCH",
    "pause":    "PAUSE",
    "paused":   "PAUSE",
    "resume":   "RESUME",
    "resumed":  "RESUME",
    "unpause":  "RESUME",
    "stop":     "STOP",
    "stopped":  "STOP",
    "exit":     "STOP",
    "like":     "LIKE",
    "liked":    "LIKE",
    "thumbsup": "LIKE",
    "rate":     "RATE",
    "rated":    "RATE",
    "search":   "SEARCH",
    "query":    "SEARCH",
}


class EventNormalizer:
    """
    Normalizes event fields to a canonical schema.

    Handles different field names across API versions and client types:
      - Resolves userId from aliases (memberId, customerId, etc.)
      - Standardizes action strings to uppercase canonical form
      - Normalizes movie ID field names

    In PyFlink, use as: stream.map(EventNormalizer().normalize)
    """

    def __init__(self) -> None:
        self.total_processed   = 0
        self.total_transformed = 0

    def normalize(self, event: dict) -> dict:
        """
        Normalize a validated event to the canonical schema.

        Steps:
          1. Resolve user ID from any alias to "userId"
          2. Normalize action string to uppercase canonical form
          3. Resolve movie ID field name to "movieId"
          4. Strip whitespace from string fields
          5. Add normalization metadata flags
        """
        self.total_processed += 1
        normalized = dict(event)
        was_transformed = False

        for alias, canonical in USER_ID_ALIASES.items():
            if alias in normalized and alias != canonical:
                value = normalized.pop(alias)
                if canonical not in normalized:
                    normalized[canonical] = value
                    was_transformed = True
                    logger.debug("Normalized field: %s -> %s (value=%s)", alias, canonical, value)

        raw_action = normalized.get("action", "")
        canonical_action = ACTION_NORMALIZATIONS.get(raw_action.lower(), raw_action.upper())
        if raw_action != canonical_action:
            normalized["source_action"] = raw_action
            normalized["action"] = canonical_action
            was_transformed = True
            logger.debug("Normalized action: '%s' -> '%s'", raw_action, canonical_action)

        for alias, canonical in MOVIE_ID_ALIASES.items():
            if alias in normalized and alias != canonical:
                value = normalized.pop(alias)
                if canonical not in normalized:
                    normalized[canonical] = value
                    was_transformed = True

        for field in ("query",):
            if field in normalized and isinstance(normalized[field], str):
                stripped = normalized[field].strip().lower()
                if stripped != normalized[field]:
                    normalized[field] = stripped
                    was_transformed = True

        normalized["_normalized"] = True
        normalized["_was_transformed"] = was_transformed

        if was_transformed:
            self.total_transformed += 1

        logger.debug(
            "Normalized event | action=%s | userId=%s | transformed=%s",
            normalized.get("action"),
            normalized.get("userId"),
            was_transformed,
        )

        return normalized

    def stats(self) -> dict:
        """Return normalization statistics."""
        transform_rate = (
            (self.total_transformed / self.total_processed * 100)
            if self.total_processed > 0 else 0.0
        )
        return {
            "total_processed":   self.total_processed,
            "total_transformed": self.total_transformed,
            "transform_rate":    f"{transform_rate:.1f}%",
        }
