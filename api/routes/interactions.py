import os
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status

from api.schemas.events import (
    EventPublishedResponse,
    LikeEvent,
    RateEvent,
    SearchEvent,
)
from producer.kafka.producer import KafkaEventProducer, get_producer
from utils.logger import get_logger

logger = get_logger(__name__)

router = APIRouter(prefix="/interactions", tags=["Interaction Events"])

MOVIE_EVENTS_TOPIC  = os.getenv("KAFKA_TOPIC_MOVIE_EVENTS",  "movie-events")
SEARCH_EVENTS_TOPIC = os.getenv("KAFKA_TOPIC_SEARCH_EVENTS", "search-events")


@router.post(
    "/like",
    response_model=EventPublishedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Record a LIKE event",
    description="Published when a user likes a movie. Creates a User -> LIKED -> Movie edge in the graph.",
)
async def like(
    event: LikeEvent,
    producer: Annotated[KafkaEventProducer, Depends(get_producer)],
) -> EventPublishedResponse:
    """Publishes a LIKE event to Kafka."""
    payload = event.model_dump()
    user_id = payload.get("userId") or payload.get("memberId") or payload.get("customerId")

    try:
        producer.produce(
            topic=MOVIE_EVENTS_TOPIC,
            value=payload,
            key=f"user_{user_id}",
        )
    except Exception as exc:
        logger.error("Failed to produce LIKE event: %s", exc)
        raise HTTPException(status_code=503, detail=str(exc))

    logger.info("LIKE event published | userId=%s | movieId=%s", user_id, payload["movieId"])
    return EventPublishedResponse(event_id=event.event_id, topic=MOVIE_EVENTS_TOPIC, action="LIKE")


@router.post(
    "/rate",
    response_model=EventPublishedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Record a RATE event",
    description="Published when a user rates a movie (0.0-5.0 stars). Creates/updates a User -> RATED -> Movie edge.",
)
async def rate(
    event: RateEvent,
    producer: Annotated[KafkaEventProducer, Depends(get_producer)],
) -> EventPublishedResponse:
    """Publishes a RATE event to Kafka."""
    payload = event.model_dump()
    user_id = payload.get("userId") or payload.get("memberId") or payload.get("customerId")

    try:
        producer.produce(
            topic=MOVIE_EVENTS_TOPIC,
            value=payload,
            key=f"user_{user_id}",
        )
    except Exception as exc:
        logger.error("Failed to produce RATE event: %s", exc)
        raise HTTPException(status_code=503, detail=str(exc))

    logger.info("RATE event published | userId=%s | movieId=%s | rating=%s",
                user_id, payload["movieId"], payload["rating"])
    return EventPublishedResponse(event_id=event.event_id, topic=MOVIE_EVENTS_TOPIC, action="RATE")


@router.post(
    "/search",
    response_model=EventPublishedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Record a SEARCH event",
    description="Published when a user submits a search query. Creates a User -> SEARCHED -> Keyword edge.",
)
async def search(
    event: SearchEvent,
    producer: Annotated[KafkaEventProducer, Depends(get_producer)],
) -> EventPublishedResponse:
    """
    Publishes a SEARCH event to the search-events topic.

    Search events use a separate topic because they have a different schema
    (no movieId, has query) and different downstream processing requirements.
    """
    payload = event.model_dump()
    user_id = payload.get("userId") or payload.get("memberId") or payload.get("customerId")

    try:
        producer.produce(
            topic=SEARCH_EVENTS_TOPIC,
            value=payload,
            key=f"user_{user_id}",
        )
    except Exception as exc:
        logger.error("Failed to produce SEARCH event: %s", exc)
        raise HTTPException(status_code=503, detail=str(exc))

    logger.info("SEARCH event published | userId=%s | query='%s'", user_id, payload["query"])
    return EventPublishedResponse(event_id=event.event_id, topic=SEARCH_EVENTS_TOPIC, action="SEARCH")
