# Netflix RDG Ingestion Pipeline

A production-quality learning project implementing Netflix's Real-Time Distributed Graph (RDG) architecture in two parts.

Built with **Python 3.12 · FastAPI · Apache Kafka (KRaft) · Apache Flink (PyFlink) · Neo4j · Docker Compose**.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        CLIENT (curl / Postman)                       │
└───────────────────────────────┬─────────────────────────────────────┘
                                │ HTTP POST
┌───────────────────────────────▼─────────────────────────────────────┐
│               PART 1 — FastAPI REST API  (:8000)                     │
│   /watch  /pause  /resume  /stop  /like  /rate  /search             │
└────────────────────┬────────────────────────────────────────────────┘
                     │ Kafka Producer
          ┌──────────┼──────────────────────────┐
          │          │                          │
  ┌───────▼──────┐  ┌▼────────────┐  ┌─────────▼──────┐
  │ movie-events │  │search-events│  │  user-events   │
  └───────┬──────┘  └──────┬──────┘  └────────┬───────┘
          └──────────┬──────┘─────────────────┘
                     │ KafkaSource (PyFlink)
┌────────────────────▼────────────────────────────────────────────────┐
│              PART 1 — PyFlink Streaming Job                          │
│  Stage 1 │ Deserialize   Stage 4 │ Enrich                           │
│  Stage 2 │ Validate      Stage 5 │ Stateful (ValueState/MapState)   │
│  Stage 3 │ Normalize     Stage 6 │ Graph Builder → Nodes + Edges    │
└────────────────────┬────────────────────────────────────────────────┘
                     │ Produces to
              ┌──────▼──────────┐
              │  graph-records  │   ← Kafka topic
              └──────┬──────────┘
                     │ Consumes from
┌────────────────────▼────────────────────────────────────────────────┐
│              PART 2 — Data Mesh Service  (:8001)                     │
│                                                                      │
│  ┌─────────────┐    ┌────────────┐    ┌──────────────────────────┐  │
│  │  Validator  │───▶│   Router   │───▶│  Neo4jWriter (MERGE)     │  │
│  └──────┬──────┘    └────────────┘    └──────────────────────────┘  │
│         │                                      │                     │
│  Invalid│                               Success│Failure             │
│         ▼                                      ▼       ▼            │
│  graph-records-invalid          Commit Offset  RetryMgr             │
│                                                        │(exhausted) │
│                                                        ▼            │
│                                              graph-records-dlq       │
│                                                        │            │
│                                               Commit Offset          │
│                                                                      │
│  GET /health  ·  GET /metrics                                        │
└────────────────────┬────────────────────────────────────────────────┘
                     │ Writes
              ┌──────▼──────────┐
              │     Neo4j       │   ← http://localhost:7474
              │  (Graph DB)     │
              └─────────────────┘
```

---

## Part 1 — Ingestion & Processing

> See original documentation below.

**Stack:** FastAPI · confluent-kafka · PyFlink · Docker

**Produces to:** `movie-events`, `search-events`, `user-events` → PyFlink → `graph-records`

---

## Part 2 — Data Mesh (NEW)

**Stack:** FastAPI · aiokafka · Neo4j Python Driver · Pydantic v2 · structlog · Prometheus

### What it does

| Responsibility | Implementation |
|---|---|
| Consume `graph-records` | `GraphConsumer` (aiokafka, manual offset commit) |
| Validate schema | `record_validator` (Pydantic v2 discriminated union) |
| Route to writer | `RecordRouter` (writers dict, consumer knows nothing about Neo4j) |
| Persist to Neo4j | `Neo4jWriter` (MERGE — idempotent, no duplicates ever) |
| Retry on failure | `with_retry()` (exponential backoff: 1s→2s→4s→8s→16s) |
| Dead Letter Queue | `DLQPublisher` (Kafka headers carry failure reason + timestamp) |
| Invalid messages | `InvalidPublisher` → `graph-records-invalid` topic |
| Observability | Prometheus metrics + structlog JSON logging |
| Health endpoint | `GET /health` → kafka, neo4j, consumer status |

### Project Structure

```
data_mesh/
├── app/
│   ├── config/
│   │   └── settings.py          ← Pydantic BaseSettings (env-driven)
│   ├── schemas/
│   │   └── graph_record.py      ← NodeRecord, EdgeRecord, GraphRecord union
│   ├── validators/
│   │   └── record_validator.py  ← validate() → ValidationResult
│   ├── writers/
│   │   ├── base.py              ← Abstract Writer interface
│   │   └── neo4j_writer.py      ← MERGE nodes and edges
│   ├── router/
│   │   └── record_router.py     ← Maps type → writer method
│   ├── retry/
│   │   └── retry_manager.py     ← with_retry() exponential backoff
│   ├── dlq/
│   │   └── dlq_publisher.py     ← DLQPublisher + InvalidPublisher
│   ├── metrics/
│   │   └── prometheus_metrics.py ← All Prometheus counters/histograms
│   ├── consumer/
│   │   └── graph_consumer.py    ← Main async consume loop
│   ├── services/
│   │   └── health_service.py    ← Aggregated health checks
│   ├── utils/
│   │   └── logging.py           ← structlog configuration
│   └── main.py                  ← FastAPI app + lifespan
├── Dockerfile                   ← Python 3.12-slim, Poetry, non-root user
├── pyproject.toml               ← Poetry config + all dependencies
└── .env.example                 ← All env vars documented
```

### Kafka Topics

| Topic | Role | Retention |
|---|---|---|
| `graph-records` | Input — PyFlink output | 24 hours |
| `graph-records-invalid` | Schema validation failures | 24 hours |
| `graph-records-dlq` | Retry-exhausted messages | **30 days** |

### Prometheus Metrics

| Metric | Type | Labels |
|---|---|---|
| `records_received_total` | Counter | `topic` |
| `records_processed_total` | Counter | `record_type`, `destination` |
| `records_failed_total` | Counter | `record_type`, `reason` |
| `records_retried_total` | Counter | `record_type` |
| `invalid_messages_total` | Counter | `validation_error` |
| `dlq_messages_total` | Counter | `record_type` |
| `neo4j_write_latency_seconds` | Histogram | `operation` |
| `processing_latency_seconds` | Histogram | `record_type`, `outcome` |
| `consumer_lag` | Gauge | `topic`, `partition` |

### Offset Commit Contract

```
Message polled
    │
    ├── JSON decode fails    → publish to invalid → COMMIT
    ├── Pydantic invalid     → publish to invalid → COMMIT
    ├── Write succeeds       → COMMIT
    └── All retries fail     → publish to DLQ     → COMMIT
```

**Offset is NEVER committed before a safe outcome. No message is ever lost.**

---

## Quick Start (Full Stack)

### Prerequisites
- Docker Desktop (Compose v2)
- At least 6 GB RAM allocated to Docker

### Step 1: Start all services

```bash
cd /path/to/TechBlog
docker compose -f docker/docker-compose.yml up -d --build
```

This starts:
- **kafka** — KRaft broker on `localhost:9092`
- **kafka-init** — Creates all 6 topics (one-shot, exits)
- **jobmanager** — Flink Job Manager on `localhost:8081`
- **taskmanager** — Flink Task Manager
- **api** — FastAPI ingestion API on `localhost:8000`
- **neo4j** — Graph database on `localhost:7474` (UI) / `localhost:7687` (Bolt)
- **data-mesh** — Data Mesh consumer + writer on `localhost:8001`

### Step 2: Verify all services

```bash
docker compose -f docker/docker-compose.yml ps

# Check Data Mesh health
curl http://localhost:8001/health | python3 -m json.tool
# Expected:
# {
#   "kafka_connected": true,
#   "neo4j_connected": true,
#   "consumer_running": true,
#   "status": "healthy"
# }
```

### Step 3: Submit the PyFlink job (Part 1)

```bash
docker exec flink-jobmanager \
    flink run -py /opt/flink/jobs/pipeline_job.py \
    --jobmanager localhost:8081
```

### Step 4: Send test events via REST API (Part 1)

```bash
bash scripts/send_test_events.sh
```

### Step 5: Inject test graph records directly (Part 2)

```bash
bash scripts/test_data_mesh.sh
```

### Step 6: Verify the graph in Neo4j Browser

Open **http://localhost:7474** → Login: `neo4j` / `neo4jpassword`

```cypher
-- See all nodes and edges
MATCH (n) RETURN n LIMIT 50

-- See all users and what they watched
MATCH (u:User)-[:WATCHED]->(m:Movie) RETURN u.id, m.title

-- See the complete graph
MATCH p = ()-[]->() RETURN p LIMIT 100
```

### Step 7: Check Prometheus metrics

```bash
curl http://localhost:8001/metrics | grep -E "records_|neo4j_|consumer_lag"
```

---

## Data Mesh Endpoint Reference

| Endpoint | Method | Description |
|---|---|---|
| `http://localhost:8001/` | GET | Service info + links |
| `http://localhost:8001/health` | GET | Kafka + Neo4j + consumer status |
| `http://localhost:8001/metrics` | GET | Prometheus text exposition |
| `http://localhost:8001/docs` | GET | Interactive Swagger UI |

---

## Adding a New Writer (Future Extension)

To add `ElasticWriter` without touching consumer or router:

```python
# 1. Create app/writers/elastic_writer.py
class ElasticWriter(Writer):
    async def write_node(self, record: NodeRecord) -> None: ...
    async def write_edge(self, record: EdgeRecord) -> None: ...
    async def close(self) -> None: ...
    async def health_check(self) -> bool: ...

# 2. Register in app/main.py lifespan (one line):
router = RecordRouter(
    writers={
        "NODE": neo4j_writer,   # existing
        "EDGE": neo4j_writer,   # existing
        # "NODE": elastic_writer  ← fan-out: both writers in future
    }
)
```

Zero changes to `GraphConsumer`, `RecordRouter`, or any validator.

---

## Netflix Comparison

| Feature | This Project | Netflix Production |
|---|---|---|
| Message broker | Single Kafka broker (KRaft) | Hundreds of brokers, multi-AZ |
| Graph DB | Neo4j Community (local) | Neo4j Enterprise cluster + KVDAL |
| State storage | HashMapStateBackend | EmbeddedRocksDBStateBackend → S3 |
| Consumer | aiokafka (single process) | Custom librdkafka client, K8s pods |
| Metrics | Prometheus + client | Netflix Atlas (Spectator) |
| Config | Pydantic BaseSettings | Archaius (dynamic, runtime) |
| Schema registry | Pydantic v2 | Confluent Schema Registry (Avro) |
| DLQ | Kafka topic (30-day retention) | Dedicated DLQ cluster + auto-replay |
| Deployment | Docker Compose | Kubernetes + HPA on consumer_lag |

---

## Part 1 Reference

### API Endpoints

```bash
# WATCH
curl -X POST http://localhost:8000/playback/watch \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"movieId":20}'

# LIKE
curl -X POST http://localhost:8000/interactions/like \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"movieId":20}'

# SEARCH
curl -X POST http://localhost:8000/interactions/search \
     -H "Content-Type: application/json" \
     -d '{"userId":1,"query":"Batman"}'
```

Full Swagger UI: **http://localhost:8000/docs**

### Pipeline Stages (PyFlink)

| Stage | Description |
|---|---|
| 1 — Deserialize | JSON bytes → Python dict |
| 2 — Validate | Reject missing userId / invalid movieId |
| 3 — Normalize | Field aliases: memberId/customerId → userId |
| 4 — Enrich | Join movie catalog + user catalog |
| 5 — Stateful | Track session, history (ValueState/MapState) |
| 6 — Graph Builder | Convert event → NODE + EDGE records → `graph-records` |

---

## Learning Resources

- [Netflix Tech Blog: How Netflix Built a Real-Time Distributed Graph](https://netflixtechblog.com/how-netflix-built-a-real-time-distributed-graph-6d300bfcf7ef)
- [Apache Flink Documentation](https://nightlies.apache.org/flink/flink-docs-release-1.18/)
- [Neo4j Python Driver Docs](https://neo4j.com/docs/python-manual/current/)
- [aiokafka Documentation](https://aiokafka.readthedocs.io/)
- [Pydantic v2 Documentation](https://docs.pydantic.dev/latest/)
- [structlog Documentation](https://www.structlog.org/)
- [Prometheus Python Client](https://github.com/prometheus/client_python)
