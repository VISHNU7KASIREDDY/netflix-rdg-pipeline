# models/__init__.py
# Expose top-level symbols for convenient imports across the codebase.

from models.user import User, USERS_DB, VALID_USER_IDS
from models.movie import Movie, MOVIES_DB, VALID_MOVIE_IDS

__all__ = [
    "User", "USERS_DB", "VALID_USER_IDS",
    "Movie", "MOVIES_DB", "VALID_MOVIE_IDS",
]
