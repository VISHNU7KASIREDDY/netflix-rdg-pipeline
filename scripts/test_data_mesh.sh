#!/usr/bin/env bash
# =============================================================================
# scripts/test_data_mesh.sh
# =============================================================================
# Sends test graph records directly to the Kafka graph-records topic to verify
# the Data Mesh pipeline end-to-end.
#
# Prerequisites:
#   - All services running: docker compose -f docker/docker-compose.yml up -d
#   - Data Mesh healthy:    curl http://localhost:8001/health
#
# What this script tests:
#   1. Valid NODE (User)     → should appear in Neo4j
#   2. Valid NODE (Movie)    → should appear in Neo4j
#   3. Valid EDGE (WATCHED)  → should appear in Neo4j
#   4. Invalid message       → should appear in graph-records-invalid
#   5. NODE with extra props → MERGE + SET should update the node
# =============================================================================

set -euo pipefail

KAFKA_CONTAINER="kafka"
TOPIC="graph-records"
BOOTSTRAP="kafka:29092"

log() { echo -e "\033[1;36m[TEST]\033[0m $*"; }
ok()  { echo -e "\033[1;32m[ OK ]\033[0m $*"; }
sep() { echo -e "\n\033[1;33m$(printf '═%.0s' {1..60})\033[0m"; }

sep
log "Starting Data Mesh integration tests"
log "Target topic: $TOPIC"
sep

# Helper: produce a single JSON message to Kafka
produce() {
  local payload="$1"
  echo "$payload" | docker exec -i "$KAFKA_CONTAINER" \
    kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TOPIC"
}

# ── Test 1: User node ─────────────────────────────────────────────────────────
sep
log "Test 1: Producing User NODE..."
produce '{"type":"NODE","label":"User","id":"user_101","properties":{"name":"Alice Johnson","country":"India","plan":"Premium"}}'
ok "User node sent → expect MERGE (n:User {id: \"user_101\"}) in Neo4j"

sleep 1

# ── Test 2: Movie node ────────────────────────────────────────────────────────
log "Test 2: Producing Movie NODE..."
produce '{"type":"NODE","label":"Movie","id":"movie_456","properties":{"title":"Inception","genre":"Sci-Fi","year":2010}}'
ok "Movie node sent → expect MERGE (n:Movie {id: \"movie_456\"}) in Neo4j"

sleep 1

# ── Test 3: Genre node ────────────────────────────────────────────────────────
log "Test 3: Producing Genre NODE..."
produce '{"type":"NODE","label":"Genre","id":"genre_scifi","properties":{"name":"Sci-Fi"}}'
ok "Genre node sent → expect MERGE (n:Genre {id: \"genre_scifi\"}) in Neo4j"

sleep 1

# ── Test 4: WATCHED edge ──────────────────────────────────────────────────────
log "Test 4: Producing WATCHED EDGE..."
produce '{"type":"EDGE","relationship":"WATCHED","from":"user_101","to":"movie_456","properties":{"timestamp":1712000000,"completed":true,"watch_seconds":6840}}'
ok "WATCHED edge sent → expect (user_101)-[:WATCHED]->(movie_456) in Neo4j"

sleep 1

# ── Test 5: LIKED edge ────────────────────────────────────────────────────────
log "Test 5: Producing LIKED EDGE..."
produce '{"type":"EDGE","relationship":"LIKED","from":"user_101","to":"movie_456","properties":{"timestamp":1712001000}}'
ok "LIKED edge sent → expect (user_101)-[:LIKED]->(movie_456) in Neo4j"

sleep 1

# ── Test 6: RATED edge ───────────────────────────────────────────────────────
log "Test 6: Producing RATED EDGE..."
produce '{"type":"EDGE","relationship":"RATED","from":"user_101","to":"movie_456","properties":{"rating":4.8,"timestamp":1712002000}}'
ok "RATED edge sent → expect (user_101)-[:RATED {rating: 4.8}]->(movie_456)"

sleep 1

# ── Test 7: MERGE idempotency — send the same User node again ────────────────
log "Test 7: Testing idempotency — re-sending User node with updated plan..."
produce '{"type":"NODE","label":"User","id":"user_101","properties":{"name":"Alice Johnson","country":"India","plan":"Standard"}}'
ok "Same user_101 re-sent with plan=Standard → MERGE should UPDATE, not duplicate"

sleep 1

# ── Test 8: Invalid message — missing required field ─────────────────────────
log "Test 8: Sending invalid message (missing 'label' field)..."
produce '{"type":"NODE","id":"broken_001","properties":{"foo":"bar"}}'
ok "Invalid message sent → should appear in graph-records-invalid topic"

sleep 1

# ── Test 9: Invalid message — malformed JSON ──────────────────────────────────
log "Test 9: Sending malformed JSON..."
echo '{not valid json' | docker exec -i "$KAFKA_CONTAINER" \
  kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --topic "$TOPIC" 2>/dev/null || true
ok "Malformed JSON sent → should appear in graph-records-invalid topic"

sleep 1

# ── Test 10: Second user + cross-user edge ────────────────────────────────────
log "Test 10: Producing second User and SEARCHED edge..."
produce '{"type":"NODE","label":"User","id":"user_202","properties":{"name":"Bob Smith","country":"US","plan":"Basic"}}'
sleep 0.5
produce '{"type":"NODE","label":"Keyword","id":"kw_inception","properties":{"term":"Inception"}}'
sleep 0.5
produce '{"type":"EDGE","relationship":"SEARCHED","from":"user_202","to":"kw_inception","properties":{"timestamp":1712005000}}'
ok "Second user + keyword + SEARCHED edge sent"

sep
echo ""
log "All test messages sent!"
echo ""
echo "  Verify results:"
echo "  ─────────────────────────────────────────────────────────────"
echo "  Neo4j Browser:     http://localhost:7474"
echo "  Cypher query:      MATCH (n) RETURN n LIMIT 50"
echo ""
echo "  Data Mesh health:  curl http://localhost:8001/health | python3 -m json.tool"
echo "  Prometheus:        curl http://localhost:8001/metrics | grep records_"
echo ""
echo "  Invalid messages:  docker exec kafka kafka-console-consumer.sh \\"
echo "                       --bootstrap-server kafka:29092 \\"
echo "                       --topic graph-records-invalid --from-beginning"
echo ""
echo "  DLQ messages:      docker exec kafka kafka-console-consumer.sh \\"
echo "                       --bootstrap-server kafka:29092 \\"
echo "                       --topic graph-records-dlq --from-beginning"
sep
