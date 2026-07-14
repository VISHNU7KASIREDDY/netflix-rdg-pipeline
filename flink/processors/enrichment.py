from typing import Optional

from utils.logger import get_logger
from models.movie import MOVIES_DB, Movie
from models.user import USERS_DB, User

logger = get_logger(__name__)


class EventEnricher:
    """
    Joins each event with movie and user metadata from in-memory lookup tables.

    Converts bare ID references into rich event payloads. For example, a WATCH
    event with {userId: 1, movieId: 20} gets enriched with the movie title,
    genre, language, and user name/country before being passed to the graph builder.

    In a distributed Flink deployment, this would use Broadcast State to replicate
    the reference data to all task slots. Here we use simple in-process dicts.

    In PyFlink, use as: stream.map(EventEnricher().enrich)
    """

    def __init__(self) -> None:
        self.total_processed   = 0
        self.movie_hits        = 0
        self.movie_misses      = 0
        self.user_hits         = 0
        self.user_misses       = 0

        self._movie_catalog: dict = {k: v.to_dict() for k, v in MOVIES_DB.items()}
        self._user_catalog:  dict = {k: v.to_dict() for k, v in USERS_DB.items()}

        logger.info(
            "EventEnricher initialized | movies=%d | users=%d",
            len(self._movie_catalog),
            len(self._user_catalog),
        )

    def enrich(self, event: dict) -> dict:
        """
        Enrich a normalized event with movie and user metadata.

        Example — WATCH event before enrichment:
            {"userId": 1, "movieId": 20, "action": "WATCH"}

        After enrichment:
            {
                "userId": 1, "movieId": 20, "action": "WATCH",
                "title": "The Dark Knight", "genre": "Action",
                "language": "EN", "year": 2008,
                "user_name": "Alice Johnson", "user_country": "US",
                "_enriched": True
            }
        """
        self.total_processed += 1
        enriched = dict(event)

        movie_id = enriched.get("movieId")
        if movie_id is not None:
            movie_meta = self._movie_catalog.get(movie_id)
            if movie_meta:
                enriched["title"]    = movie_meta["title"]
                enriched["genre"]    = movie_meta["genre"]
                enriched["language"] = movie_meta["language"]
                enriched["year"]     = movie_meta["year"]
                # Use "content_rating" to avoid collision with the user's star rating
                enriched["content_rating"] = movie_meta.get("rating", "NR")
                self.movie_hits += 1
                logger.debug(
                    "Movie enriched | movieId=%d | title='%s' | genre=%s",
                    movie_id, movie_meta["title"], movie_meta["genre"],
                )
            else:
                enriched["title"]    = "Unknown"
                enriched["genre"]    = "Unknown"
                enriched["language"] = "Unknown"
                self.movie_misses += 1
                logger.warning("Movie not found in catalog | movieId=%d", movie_id)

        user_id = enriched.get("userId")
        if user_id is not None:
            user_meta = self._user_catalog.get(user_id)
            if user_meta:
                enriched["user_name"]         = user_meta["name"]
                enriched["user_country"]      = user_meta["country"]
                enriched["user_subscription"] = user_meta["subscription"]
                self.user_hits += 1
            else:
                enriched["user_name"]    = "Unknown"
                enriched["user_country"] = "Unknown"
                self.user_misses += 1

        enriched["_enriched"] = True
        return enriched

    def stats(self) -> dict:
        """Return enrichment statistics."""
        return {
            "total_processed": self.total_processed,
            "movie_hit_rate": (
                f"{self.movie_hits/(self.movie_hits+self.movie_misses)*100:.1f}%"
                if (self.movie_hits + self.movie_misses) > 0 else "N/A"
            ),
            "user_hit_rate": (
                f"{self.user_hits/(self.user_hits+self.user_misses)*100:.1f}%"
                if (self.user_hits + self.user_misses) > 0 else "N/A"
            ),
        }
