# =============================================================================
# docker/api/Dockerfile — FastAPI Service Image
# =============================================================================
#
# Lightweight Python image for the REST API.
# The API's only job is to accept HTTP requests and publish to Kafka.
# No heavy compute needed — a slim Python image is sufficient.
#
# Netflix equivalent:
#   Edge services are containerized Python microservices deployed behind
#   Netflix's Zuul API gateway on their cloud infrastructure.
# =============================================================================

FROM python:3.12-slim

# Set working directory
WORKDIR /app

# Install system dependencies needed by confluent-kafka (librdkafka)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libssl-dev \
    libffi-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy and install Python dependencies first (layer caching optimization)
# If requirements.txt hasn't changed, Docker reuses this cached layer
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Copy application code
# Note: In docker-compose we mount the entire project as a volume,
# so code changes are reflected immediately without rebuilding the image.
COPY . .

# Expose the FastAPI port
EXPOSE 8000

# Start Uvicorn with auto-reload for development
# Production would use: gunicorn -w 4 -k uvicorn.workers.UvicornWorker
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]
