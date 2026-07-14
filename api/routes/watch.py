import os
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status

from api.schemas.events import (
    EventPublishedResponse,
    WatchEvent,
    PauseEvent,
    ResumeEvent,
    StopEvent,
)
from producer.kafka.producer import KafkaEventProducer, get_producer
from utils.logger import get_logger

logger = get_logger(__name__)

router = APIRouter(prefix="/playback", tags=["Playback Events"])

MOVIE_EVENTS_TOPIC = os.getenv("KAFKA_TOPIC_MOVIE_EVENTS", "movie-events")


@router.post(
    "/watch",
    response_model=EventPublishedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Record a WATCH event",
    description="Publishes a WATCH event to Kafka when a user starts playing a movie.",
)
async def watch(
    event: WatchEvent,
    producer: Annotated[KafkaEventProducer, Depends(get_producer)],
) -> EventPublishedResponse:
    """
    Publishes a WATCH event to Kafka.

    Partition key is set to user_{userId} so all events from the same user
    land in the same Kafka partition, guaranteeing processing order per user.
    """
    payload = event.model_dump()
    user_id = payload.get("userId") or payload.get("memberId") or payload.get("customerId")
    partition_key = f"user_{user_id}"

    try:
        producer.produce(
            topic=MOVIE_EVENTS_TOPIC,
            value=payload,
            key=partition_key,
        )
    except Exception as exc:
        logger.error("Failed to produce WATCH event: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Failed to publish event to Kafka: {exc}",
        )

    logger.info("WATCH event published | userId=%s | movieId=%s", user_id, payload["movieId"])

    return EventPublishedResponse(
        event_id=event.event_id,
        topic=MOVIE_EVENTS_TOPIC,
        action="WATCH",
    )


@router.post(
    "/pause",
    response_model=EventPublishedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Record a PAUSE event",
    description="Published when a user pauses video playback.",
)
async def pause(
    event: PauseEvent,
    producer: Annotated[KafkaEventProducer, Depends(get_producer)],
) -> EventPublishedResponse:
    """Publishes a PAUSE event to Kafka."""
    payload = event.model_dump()
    user_id = payload.get("userId") or payload.get("memberId") or payload.get("customerId")

    try:
        producer.produce(
            topic=MOVIE_EVENTS_TOPIC,
            value=payload,
            key=f"user_{user_id}",
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))

    return EventPublishedResponse(event_id=event.event_id, topic=MOVIE_EVENTS_TOPIC, action="PAUSE")


@router.post(
    "/resume",
    response_model=EventPublishedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Record a RESUME event",
    description="Published when a user resumes paused playback.",
)
async def resume(
    event: ResumeEvent,
    producer: Annotated[KafkaEventProducer, Depends(get_producer)],
) -> EventPublishedResponse:
    """Publishes a RESUME event to Kafka."""
    payload = event.model_dump()
    user_id = payload.get("userId") or payload.get("memberId") or payload.get("customerId")

    try:
        producer.produce(
            topic=MOVIE_EVENTS_TOPIC,
            value=payload,
            key=f"user_{user_id}",
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))

    return EventPublishedResponse(event_id=event.event_id, topic=MOVIE_EVENTS_TOPIC, action="RESUME")


@router.post(
    "/stop",
    response_model=EventPublishedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Record a STOP event",
    description="Published when a user stops (exits) video playback.",
)
async def stop(
    event: StopEvent,
    producer: Annotated[KafkaEventProducer, Depends(get_producer)],
) -> EventPublishedResponse:
    """Publishes a STOP event to Kafka."""
    payload = event.model_dump()
    user_id = payload.get("userId") or payload.get("memberId") or payload.get("customerId")

    try:
        producer.produce(
            topic=MOVIE_EVENTS_TOPIC,
            value=payload,
            key=f"user_{user_id}",
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))

    return EventPublishedResponse(event_id=event.event_id, topic=MOVIE_EVENTS_TOPIC, action="STOP")
