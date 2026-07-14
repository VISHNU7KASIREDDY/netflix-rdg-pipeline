# Netflix RDG Ingestion Pipeline

A production-quality learning project implementing **Part 1: Ingestion and Processing** of Netflix's Real-Time Distributed Graph (RDG) architecture.

Built with **Python 3.12 · FastAPI · Apache Kafka (KRaft) · Apache Flink (PyFlink) · Docker Compose**.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        CLIENT (curl / Postman)                       │
└───────────────────────────────┬─────────────────────────────────────┘
                                │ HTTP POST
┌───────────────────────────────▼─────────────────────────────────────┐
│                    FastAPI REST API  (:8000)                          │
│   /watch  /pause  /resume  /stop  /like  /rate  /search              │
│   ── NO business logic ── publish-only ──────────────────────────    │
└───────────────────────────────┬─────────────────────────────────────┘
                                │ confluent-kafka Producer
              ┌─────────────────┼──────────────────────────┐
              │                 │                           │
      ┌───────▼──────┐  ┌──────▼──────┐  ┌───────────────▼──────┐
      │ movie-events │  │search-events│  │    user-events        │
      │  (3 parts)   │  │  (3 parts)  │  │    (3 parts)          │
      └───────┬──────┘  └──────┬──────┘  └───────────────┬──────┘
              └─────────────────┼──────────────────────────┘
                                │ KafkaSource (PyFlink)
┌───────────────────────────────▼─────────────────────────────────────┐
│                    PyFlink Streaming Job                              │
│                                                                       │
│  Stage 1 │ Deserialize    JSON bytes → Python dict                   │
│      ↓                                                                │
│  Stage 2 │ Validate       Reject missing userId / invalid movieId    │
│      ↓                                                                │
│  Stage 3 │ Normalize      memberId/customerId → userId               │
│      ↓                                                                │
│  Stage 4 │ Enrich         Join movieId → title, genre, language      │
│      ↓                                                                │
│  Stage 5 │ Stateful       Track session, history (ValueState)        │
│      ↓                                                                │
│  Stage 6 │ Graph Builder  Convert event → Nodes + Edges              │
└───────────────────────────────┬─────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │  In-Memory Graph       │
                    │  Printed to Console    │
                    │  Written to JSON       │
                    └───────────────────────┘
```

---

## Netflix Comparison

| This Project | Netflix Production |
|---|---|
| Single Kafka broker (KRaft) | Hundreds of brokers, multi-AZ |
| 3 Kafka topics | Thousands of topics, per-entity isolation |
| Single Flink job (all topics) | One Flink job per Kafka topic |
| In-memory Python dict graph | KVDAL on Apache Cassandra |
| HashMapStateBackend | EmbeddedRocksDBStateBackend |
| Local Docker cluster | Kubernetes + auto-scaling |
| `confluent-kafka` Python client | librdkafka-based internal client |

---

## Project Structure

```
TechBlog/
├── api/                          # FastAPI REST service
│   ├── main.py                   # App entry point, lifespan hooks
│   ├── routes/
│   │   ├── watch.py              # POST /watch /pause /resume /stop
│   │   └── interactions.py      # POST /like /rate /search
│   └── schemas/
│       └── events.py             # Pydantic models for all 7 event types
│
├── producer/                     # Kafka producer abstraction
│   └── kafka/
│       ├── config.py             # Producer config (every setting explained)
│       └── producer.py           # KafkaEventProducer class
│
├── flink/                        # PyFlink streaming job
│   ├── jobs/
│   │   └── pipeline_job.py       # Main 6-stage job + local simulation
│   └── processors/
│       ├── validation.py         # Stage 2: reject invalid events
│       ├── normalization.py      # Stage 3: canonical field names
│       ├── enrichment.py         # Stage 4: join movie/user metadata
│       └── state.py              # Stage 5: ValueState + MapState
│
├── graph/                        # In-memory graph layer
│   ├── models.py                 # Node + Edge dataclasses
│   └── graph_builder.py          # Full CRUD + event dispatch + printer
│
├── models/                       # Domain data models
│   ├── movie.py                  # Movie model + 100-entry catalog
│   └── user.py                   # User model + 50-entry store
│
├── utils/
│   └── logger.py                 # Colored structured logging
│
├── docker/
│   ├── docker-compose.yml        # All 4 services + kafka-init
│   ├── flink/Dockerfile          # PyFlink custom image
│   └── api/Dockerfile            # FastAPI slim image
│
├── scripts/
│   ├── create_topics.sh          # Idempotent topic creation
│   └── send_test_events.sh       # 14 realistic test scenarios
│
├── .env                          # Environment configuration
├── requirements.txt              # Pinned Python dependencies
└── README.md                     # This file
```

---

## Quick Start

### Prerequisites
- Docker Desktop (with Compose v2)
- At least 4 GB RAM allocated to Docker

### Step 1: Clone and start all services

```bash
cd /path/to/TechBlog
docker compose -f docker/docker-compose.yml up -d --build
```

This starts:
- **kafka** — KRaft-mode broker on `localhost:9092`
- **kafka-init** — Creates topics (one-shot, exits after)
- **jobmanager** — Flink Job Manager on `localhost:8081`
- **taskmanager** — Flink Task Manager (2 task slots)
- **api** — FastAPI on `localhost:8000`

### Step 2: Verify all services are up

```bash
docker compose -f docker/docker-compose.yml ps
```

Expected: All services in `running` or `exited` (kafka-init exits after topic creation).

### Step 3: Submit the PyFlink job

```bash
# The Flink Web UI is at http://localhost:8081
# Submit the job from the Job Manager container:
docker exec flink-jobmanager \
    flink run -py /opt/flink/jobs/pipeline_job.py \
    --jobmanager localhost:8081
```

### Step 4: Send test events

```bash
bash scripts/send_test_events.sh
```

### Step 5: Watch the graph evolve

```bash
# Tail the TaskManager logs to see graph output after each event
docker logs -f flink-taskmanager
```

---

## API Endpoints

All endpoints accept JSON and return HTTP 202 Accepted.

### Playback Events → `movie-events` topic

```bash
# WATCH
curl -X POST http://localhost:8000/playback/watch \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"movieId":20}'

# PAUSE (with position)
curl -X POST http://localhost:8000/playback/pause \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"movieId":20,"position_seconds":2700}'

# RESUME
curl -X POST http://localhost:8000/playback/resume \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"movieId":20}'

# STOP (with total watched time)
curl -X POST http://localhost:8000/playback/stop \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"movieId":20,"watched_seconds":5400}'
```

### Interaction Events

```bash
# LIKE → movie-events
curl -X POST http://localhost:8000/interactions/like \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"movieId":20}'

# RATE → movie-events
curl -X POST http://localhost:8000/interactions/rate \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"movieId":20,"rating":4.5}'

# SEARCH → search-events (separate topic!)
curl -X POST http://localhost:8000/interactions/search \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"query":"Batman"}'
```

### Field Alias Support

The normalization stage (Stage 3) accepts these aliases for the user ID:

```bash
# memberId → userId (mobile client alias)
curl -X POST http://localhost:8000/playback/watch \
     -d '{"memberId":3,"movieId":21}'

# customerId → userId (B2B client alias)
curl -X POST http://localhost:8000/playback/watch \
     -d '{"customerId":14,"movieId":35}'
```

### Swagger UI

Full interactive API documentation: **http://localhost:8000/docs**

---

## Local Simulation (Without Docker)

Test the pipeline stages locally without Kafka or Flink:

```bash
# Install dependencies
pip install -r requirements.txt

# Run the simulation (14 pre-built scenarios)
python -m flink.jobs.pipeline_job
```

This runs all 6 stages directly in Python and prints the graph to console.

---

## Expected Graph Output

After sending a WATCH → LIKE → RATE sequence, you'll see:

```
════════════════════════════════════════════════════════════
  📊 CURRENT GRAPH STATE  [Event #3: RATE | userId=1]
════════════════════════════════════════════════════════════

  NODES (4 total)
  ───────────────────────────────────────────────────────
  [User    ]  user_1                     Alice Johnson | US | premium
  [Movie   ]  movie_20                   The Dark Knight | Action | EN
  [Genre   ]  genre_Action               Action

  EDGES (3 total)
  ───────────────────────────────────────────────────────
  user_1               --WATCHED     -->  movie_20                   ✅ completed
  user_1               --LIKED       -->  movie_20
  user_1               --RATED       -->  movie_20                   ⭐ rating=4.5
  movie_20             --HAS_GENRE   -->  genre_Action

════════════════════════════════════════════════════════════
```

---

## Pipeline Stages Deep Dive

### Stage 1 — Deserialize
- Converts raw Kafka message bytes (UTF-8 JSON string) to Python dict
- Malformed JSON produces empty dict → rejected by Stage 2

### Stage 2 — Validate
**Rejection rules:**
1. Event is not a dict
2. Missing user identifier (userId / memberId / customerId)
3. Missing or unknown `action` field
4. Movie actions without a `movieId` or with invalid `movieId` (1-100)
5. RATE events with missing/invalid rating (0.0-5.0)
6. SEARCH events with empty query

**Netflix context:** Netflix filters ~5-15% of raw events at this stage. Rejected events go to a Dead Letter Queue (DLQ) topic.

### Stage 3 — Normalize
**Field aliases resolved:**
- `memberId`, `customerId`, `user_id`, `uid` → `userId`
- `contentId`, `itemId`, `movie_id` → `movieId`
- `play`, `viewed` → `WATCH`
- `unpause` → `RESUME`
- `exit` → `STOP`

### Stage 4 — Enrich
Joins every event with:
- Movie catalog → adds `title`, `genre`, `language`, `year`
- User catalog → adds `user_name`, `user_country`, `user_subscription`

**Netflix context:** Netflix uses Async I/O against EVCache (a distributed cache wrapping Memcached) for sub-millisecond enrichment lookups at millions of RPS.

### Stage 5 — Stateful Processing
**ValueState per user:** `current_movie`, `session_id`, `is_paused`, `total_watch_seconds`  
**MapState per user:** `watch_history[movieId] → {count, last_watched, total_seconds}`, `liked_movies`, `rated_movies`, `searches`

**Netflix context:** Netflix stores gigabytes of per-member state in Flink's RocksDB state backend. State is checkpointed to S3 every 1-5 minutes for fault tolerance.

### Stage 6 — Graph Builder
**Event → Graph primitives:**
| Action | Nodes Created | Edges Created |
|--------|---------------|---------------|
| WATCH | User, Movie, Genre | User→WATCHED→Movie, Movie→HAS_GENRE→Genre |
| PAUSE | — | Updates WATCHED edge properties |
| RESUME | — | Updates WATCHED edge properties |
| STOP | — | Updates WATCHED edge: completed=True |
| LIKE | User, Movie | User→LIKED→Movie |
| RATE | User, Movie | User→RATED→Movie (rating property) |
| SEARCH | User, Keyword | User→SEARCHED→Keyword |

---

## Kafka Configuration Reference

### Producer Settings (see `producer/kafka/config.py`)
| Setting | Value | Why |
|---------|-------|-----|
| `acks` | `"all"` | Wait for all ISR replicas — no data loss |
| `enable.idempotence` | `True` | Exactly-once delivery |
| `linger.ms` | `5` | Micro-batching for throughput |
| `compression.type` | `snappy` | CPU-efficient compression |
| `batch.size` | `65536` | 64KB batches |

### Consumer Settings (see `producer/kafka/config.py`)
| Setting | Value | Why |
|---------|-------|-----|
| `enable.auto.commit` | `false` | Flink manages offsets |
| `auto.offset.reset` | `earliest` | Start from oldest message |
| `isolation.level` | `read_committed` | Exactly-once semantics |

---

## Flink State Backend Reference

```
HashMapStateBackend (this project — heap memory)
├── Fast: all reads/writes from RAM
├── Limited: heap size = available JVM memory
└── Not fault-tolerant (no checkpointing to disk in demo)

EmbeddedRocksDBStateBackend (Netflix production)
├── Scalable: stores TBs of state on local disk
├── Fault-tolerant: checkpoints to S3/HDFS
├── Slower: disk I/O vs. heap access
└── Supports incremental checkpoints
```

---

## Learning Resources

- [Netflix Tech Blog: How Netflix Built a Real-Time Distributed Graph](https://netflixtechblog.com/how-netflix-built-a-real-time-distributed-graph-6d300bfcf7ef)
- [Apache Flink Documentation](https://nightlies.apache.org/flink/flink-docs-release-1.18/)
- [PyFlink API Reference](https://nightlies.apache.org/flink/flink-docs-release-1.18/api/python/)
- [Confluent Kafka Python Client](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [librdkafka Configuration Reference](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
