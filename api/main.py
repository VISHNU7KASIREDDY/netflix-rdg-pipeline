import os
import time
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from api.routes.watch import router as watch_router
from api.routes.interactions import router as interactions_router
from producer.kafka.producer import get_producer
from utils.logger import get_logger

logger = get_logger(__name__)

APP_TITLE   = os.getenv("API_TITLE",   "RDG Ingestion API")
APP_VERSION = os.getenv("API_VERSION", "1.0.0")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    """
    Application lifespan manager.

    Startup: pre-warms the Kafka producer connection.
    Shutdown: flushes buffered Kafka messages to prevent data loss.
    """
    logger.info("Starting RDG Ingestion API...")
    logger.info("Kafka bootstrap: %s", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    logger.info("Movie events topic: %s", os.getenv("KAFKA_TOPIC_MOVIE_EVENTS", "movie-events"))
    logger.info("Search events topic: %s", os.getenv("KAFKA_TOPIC_SEARCH_EVENTS", "search-events"))

    try:
        producer = get_producer()
        logger.info("Kafka producer initialized successfully")
    except Exception as exc:
        logger.warning("Kafka producer initialization failed: %s", exc)
        logger.warning("API will start but event endpoints may fail.")

    yield

    logger.info("Shutting down RDG Ingestion API...")
    try:
        producer = get_producer()
        remaining = producer.flush(timeout=10.0)
        if remaining == 0:
            logger.info("All Kafka messages flushed before shutdown")
        else:
            logger.warning("%d messages lost during shutdown", remaining)
    except Exception as exc:
        logger.error("Error during producer flush: %s", exc)


app = FastAPI(
    title=APP_TITLE,
    version=APP_VERSION,
    description="""
## RDG Ingestion Pipeline REST API

Every endpoint publishes a structured event to Apache Kafka.
All processing (validation, enrichment, graph construction) happens
downstream in the Apache Flink streaming job.

### Pipeline
```
Client -> FastAPI -> Kafka -> PyFlink -> Graph Builder -> Console Output
```

### Kafka Topics
| Topic | Events |
|-------|--------|
| `movie-events` | WATCH, PAUSE, RESUME, STOP, LIKE, RATE |
| `search-events` | SEARCH |
| `user-events` | Reserved for user profile changes |
    """,
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
)


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def request_timing_middleware(request: Request, call_next) -> Response:
    """Log every request with method, path, status code, and processing time."""
    start_time = time.perf_counter()
    response = await call_next(request)
    duration_ms = (time.perf_counter() - start_time) * 1000

    logger.info(
        "HTTP %s %s -> %d | %.1fms",
        request.method,
        request.url.path,
        response.status_code,
        duration_ms,
    )
    return response


app.include_router(watch_router,        prefix="")
app.include_router(interactions_router, prefix="")


@app.get("/health", tags=["System"], summary="Health check")
async def health_check() -> dict:
    """Returns 200 if the API is running."""
    return {
        "status": "healthy",
        "service": "rdg-ingestion-api",
        "version": APP_VERSION,
    }


@app.get("/", tags=["System"], summary="API root")
async def root() -> dict:
    """API root — returns welcome message and documentation links."""
    return {
        "message": "RDG Ingestion API",
        "version": APP_VERSION,
        "docs": "/docs",
        "redoc": "/redoc",
        "health": "/health",
        "endpoints": {
            "watch":  "POST /playback/watch",
            "pause":  "POST /playback/pause",
            "resume": "POST /playback/resume",
            "stop":   "POST /playback/stop",
            "like":   "POST /interactions/like",
            "rate":   "POST /interactions/rate",
            "search": "POST /interactions/search",
        },
    }
