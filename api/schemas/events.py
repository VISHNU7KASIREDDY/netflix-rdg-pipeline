from __future__ import annotations

import time
import uuid
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field, field_validator, model_validator


class EventAction(str, Enum):
    """Valid action types for movie and interaction events."""
    WATCH  = "WATCH"
    PAUSE  = "PAUSE"
    RESUME = "RESUME"
    STOP   = "STOP"
    LIKE   = "LIKE"
    RATE   = "RATE"
    SEARCH = "SEARCH"


class BaseEvent(BaseModel):
    """Common fields present on every event published to Kafka."""
    event_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="Unique identifier for this event instance (for deduplication).",
    )
    timestamp: float = Field(
        default_factory=time.time,
        description="Unix epoch timestamp (seconds) when the event was generated.",
    )
    source: str = Field(
        default="api",
        description="Which service produced this event.",
    )

    class Config:
        populate_by_name = True
        use_enum_values = True


class WatchEvent(BaseEvent):
    """Published when a user starts watching a movie."""
    userId: Optional[int]     = Field(None, ge=1, le=50,  description="Standard user identifier")
    memberId: Optional[int]   = Field(None, ge=1, le=50,  description="Alias for userId (older clients)")
    customerId: Optional[int] = Field(None, ge=1, le=50,  description="Alias for userId (B2B clients)")
    movieId: int               = Field(..., ge=1, le=100, description="Movie identifier")
    action: EventAction        = Field(EventAction.WATCH,  description="Event action type")

    @model_validator(mode="after")
    def require_one_user_id(self) -> "WatchEvent":
        """Ensure at least one user identifier is provided."""
        if not any([self.userId, self.memberId, self.customerId]):
            raise ValueError("One of userId, memberId, or customerId is required.")
        return self


class PauseEvent(BaseEvent):
    """Published when a user pauses playback."""
    userId: Optional[int]     = Field(None, ge=1, le=50)
    memberId: Optional[int]   = Field(None, ge=1, le=50)
    customerId: Optional[int] = Field(None, ge=1, le=50)
    movieId: int               = Field(..., ge=1, le=100)
    position_seconds: Optional[int] = Field(None, ge=0, description="Playback position when paused")
    action: EventAction = Field(EventAction.PAUSE)

    @model_validator(mode="after")
    def require_one_user_id(self) -> "PauseEvent":
        if not any([self.userId, self.memberId, self.customerId]):
            raise ValueError("One of userId, memberId, or customerId is required.")
        return self


class ResumeEvent(BaseEvent):
    """Published when a user resumes paused playback."""
    userId: Optional[int]     = Field(None, ge=1, le=50)
    memberId: Optional[int]   = Field(None, ge=1, le=50)
    customerId: Optional[int] = Field(None, ge=1, le=50)
    movieId: int               = Field(..., ge=1, le=100)
    action: EventAction = Field(EventAction.RESUME)

    @model_validator(mode="after")
    def require_one_user_id(self) -> "ResumeEvent":
        if not any([self.userId, self.memberId, self.customerId]):
            raise ValueError("One of userId, memberId, or customerId is required.")
        return self


class StopEvent(BaseEvent):
    """Published when a user stops watching (closes player or navigates away)."""
    userId: Optional[int]     = Field(None, ge=1, le=50)
    memberId: Optional[int]   = Field(None, ge=1, le=50)
    customerId: Optional[int] = Field(None, ge=1, le=50)
    movieId: int               = Field(..., ge=1, le=100)
    watched_seconds: Optional[int] = Field(None, ge=0, description="Total seconds watched before stopping")
    action: EventAction = Field(EventAction.STOP)

    @model_validator(mode="after")
    def require_one_user_id(self) -> "StopEvent":
        if not any([self.userId, self.memberId, self.customerId]):
            raise ValueError("One of userId, memberId, or customerId is required.")
        return self


class LikeEvent(BaseEvent):
    """Published when a user likes a movie."""
    userId: Optional[int]     = Field(None, ge=1, le=50)
    memberId: Optional[int]   = Field(None, ge=1, le=50)
    customerId: Optional[int] = Field(None, ge=1, le=50)
    movieId: int               = Field(..., ge=1, le=100)
    action: EventAction = Field(EventAction.LIKE)

    @model_validator(mode="after")
    def require_one_user_id(self) -> "LikeEvent":
        if not any([self.userId, self.memberId, self.customerId]):
            raise ValueError("One of userId, memberId, or customerId is required.")
        return self


class RateEvent(BaseEvent):
    """Published when a user assigns a star rating to a movie."""
    userId: Optional[int]     = Field(None, ge=1, le=50)
    memberId: Optional[int]   = Field(None, ge=1, le=50)
    customerId: Optional[int] = Field(None, ge=1, le=50)
    movieId: int               = Field(..., ge=1, le=100)
    rating: float              = Field(..., ge=0.0, le=5.0, description="Rating between 0.0 and 5.0")
    action: EventAction = Field(EventAction.RATE)

    @model_validator(mode="after")
    def require_one_user_id(self) -> "RateEvent":
        if not any([self.userId, self.memberId, self.customerId]):
            raise ValueError("One of userId, memberId, or customerId is required.")
        return self


class SearchEvent(BaseEvent):
    """
    Published when a user submits a search query.
    Goes to a separate search-events topic because the schema differs
    from playback events (no movieId, has query field).
    """
    userId: Optional[int]     = Field(None, ge=1, le=50)
    memberId: Optional[int]   = Field(None, ge=1, le=50)
    customerId: Optional[int] = Field(None, ge=1, le=50)
    query: str                 = Field(..., min_length=1, max_length=500, description="Search query string")
    action: EventAction = Field(EventAction.SEARCH)

    @model_validator(mode="after")
    def require_one_user_id(self) -> "SearchEvent":
        if not any([self.userId, self.memberId, self.customerId]):
            raise ValueError("One of userId, memberId, or customerId is required.")
        return self

    @field_validator("query")
    @classmethod
    def strip_query(cls, v: str) -> str:
        """Remove leading/trailing whitespace from search queries."""
        return v.strip()


class EventPublishedResponse(BaseModel):
    """Standardized response for all event publishing endpoints."""
    status: str  = "published"
    event_id: str
    topic: str
    action: str
    message: str = "Event successfully published to Kafka"
