FROM python:3.12-slim

# ── Metadata ──────────────────────────────────────────────────────────────────
LABEL maintainer="Netflix RDG Team"
LABEL description="Netflix RDG Data Mesh — Kafka consumer + Neo4j writer service"
LABEL version="1.0.0"

# ── System dependencies ───────────────────────────────────────────────────────
# curl is used by Docker health check; gcc needed for some native Python wheels.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        curl \
        gcc \
    && rm -rf /var/lib/apt/lists/*

# ── Working directory ─────────────────────────────────────────────────────────
WORKDIR /app

# ── Install Poetry ────────────────────────────────────────────────────────────
# Pin the Poetry version to ensure reproducible builds.
# Netflix pins ALL toolchain versions in their base images.
ENV POETRY_VERSION=1.8.4 \
    POETRY_HOME=/opt/poetry \
    POETRY_VIRTUALENVS_CREATE=false \
    POETRY_NO_INTERACTION=1

RUN pip install --no-cache-dir "poetry==${POETRY_VERSION}"

# ── Install Python dependencies ───────────────────────────────────────────────
# Copy only the dependency files first — Docker layer cache means this layer
# is only rebuilt when pyproject.toml or poetry.lock changes, not on every
# source code change.  This is a significant build-time optimization.
COPY pyproject.toml poetry.lock* ./

RUN poetry install --no-root --only main

# ── Copy application source ───────────────────────────────────────────────────
COPY app/ ./app/

# ── Non-root user ─────────────────────────────────────────────────────────────
# Running as a non-root user is a security best practice.
# Netflix enforces this via OPA (Open Policy Agent) admission controllers.
RUN addgroup --system datamesh \
    && adduser --system --ingroup datamesh datamesh
USER datamesh

# ── Runtime configuration ─────────────────────────────────────────────────────
EXPOSE 8001

# Docker health check — pings /health every 30s.
# If it fails 3 consecutive times the container is marked unhealthy.
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:8001/health || exit 1

# ── Start the service ─────────────────────────────────────────────────────────
CMD ["uvicorn", "app.main:app", \
     "--host", "0.0.0.0", \
     "--port", "8001", \
     "--workers", "1", \
     "--loop", "asyncio", \
     "--log-level", "warning"]
# workers=1: we use asyncio concurrency, not process-level parallelism.
# log-level=warning: structlog handles application logs; uvicorn only logs errors.
