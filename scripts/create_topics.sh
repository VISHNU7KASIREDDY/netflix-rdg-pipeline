#!/usr/bin/env bash
# =============================================================================
# scripts/create_topics.sh — Kafka Topic Creation Script
# =============================================================================
#
# Why this script exists:
#   We disable auto-topic-creation in Kafka (auto.create.topics.enable=false)
#   so we control partition count and replication factor explicitly.
#   This script is idempotent — safe to run multiple times.
#
# Usage:
#   From host machine: bash scripts/create_topics.sh
#   From kafka-init container: Already called automatically by docker-compose
#
# Netflix equivalent:
#   Netflix provisions Kafka topics via their internal "Topic Management Service"
#   which enforces naming conventions, validates partition counts, and
#   tracks topic ownership (which team owns which topic).
# =============================================================================

set -euo pipefail

KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP_SERVERS:-"localhost:9092"}
PARTITIONS=3
REPLICATION_FACTOR=1

echo "============================================"
echo "  Creating Kafka Topics"
echo "  Bootstrap: $KAFKA_BOOTSTRAP"
echo "  Partitions: $PARTITIONS | Replication: $REPLICATION_FACTOR"
echo "============================================"

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
for i in {1..30}; do
    if kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" --list &>/dev/null 2>&1; then
        echo "✅ Kafka is ready!"
        break
    fi
    echo "  Attempt $i/30 — waiting..."
    sleep 2
done

# =============================================================================
# movie-events — Watch, Pause, Resume, Stop, Like, Rate actions
# High volume topic — 3 partitions for parallelism
# Netflix would use 100+ partitions for this topic at scale
# =============================================================================
kafka-topics.sh \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --create \
    --if-not-exists \
    --topic movie-events \
    --partitions "$PARTITIONS" \
    --replication-factor "$REPLICATION_FACTOR" \
    --config retention.ms=86400000 \
    --config compression.type=snappy
echo "✅ Created: movie-events"

# =============================================================================
# search-events — Search queries
# Separate topic because:
#   1. Different schema (no movieId, has query)
#   2. Different volume than playback events
#   3. May need NLP pre-processing pipeline
# Netflix routes search events to a dedicated Elasticsearch pipeline
# =============================================================================
kafka-topics.sh \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --create \
    --if-not-exists \
    --topic search-events \
    --partitions "$PARTITIONS" \
    --replication-factor "$REPLICATION_FACTOR" \
    --config retention.ms=86400000 \
    --config compression.type=snappy
echo "✅ Created: search-events"

# =============================================================================
# user-events — User profile changes, account events
# Lowest volume. Reserved for future use (account updates, subscription changes)
# =============================================================================
kafka-topics.sh \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --create \
    --if-not-exists \
    --topic user-events \
    --partitions "$PARTITIONS" \
    --replication-factor "$REPLICATION_FACTOR" \
    --config retention.ms=604800000
echo "✅ Created: user-events"

# List all topics to confirm
echo ""
echo "============================================"
echo "  All Topics:"
kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" --list
echo "============================================"
