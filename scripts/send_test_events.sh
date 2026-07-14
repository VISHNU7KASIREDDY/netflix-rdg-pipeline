#!/usr/bin/env bash
# =============================================================================
# scripts/send_test_events.sh — Test Event Sender
# =============================================================================
#
# Why this script exists:
#   Sends realistic test events to all 7 API endpoints.
#   Use this to verify the full pipeline end-to-end:
#     API → Kafka → Flink → Graph Output
#
# Prerequisites:
#   - docker compose up (all services running)
#   - Kafka topics created (kafka-init container runs this automatically)
#
# Usage:
#   bash scripts/send_test_events.sh
#   bash scripts/send_test_events.sh http://localhost:8000   # custom base URL
# =============================================================================

set -euo pipefail

BASE_URL="${1:-http://localhost:8000}"
DELAY=0.5  # Seconds between events (gives Flink time to process each one)

# Color codes
GREEN="\033[32m"
YELLOW="\033[33m"
BLUE="\033[34m"
CYAN="\033[36m"
RESET="\033[0m"

echo ""
echo -e "${CYAN}============================================================${RESET}"
echo -e "${CYAN}  Netflix RDG Pipeline — Test Event Sender${RESET}"
echo -e "${CYAN}  Target: $BASE_URL${RESET}"
echo -e "${CYAN}============================================================${RESET}"
echo ""

send() {
    local method="$1"
    local endpoint="$2"
    local data="$3"
    local description="$4"

    echo -e "${YELLOW}📤 $description${RESET}"
    echo -e "   ${BLUE}POST $BASE_URL$endpoint${RESET}"
    echo -e "   Payload: $data"

    response=$(curl -s -X "$method" \
        -H "Content-Type: application/json" \
        -d "$data" \
        "$BASE_URL$endpoint" 2>&1)

    echo -e "   ${GREEN}Response: $response${RESET}"
    echo ""
    sleep "$DELAY"
}

# ── Scenario 1: User 1 starts watching The Dark Knight (movieId=20) ──────────
send POST "/playback/watch" \
    '{"userId":1,"movieId":20}' \
    "User 1 starts watching The Dark Knight"

# ── Scenario 2: User 3 uses memberId alias (tests normalization) ──────────────
send POST "/playback/watch" \
    '{"memberId":3,"movieId":21}' \
    "User 3 (memberId alias) starts watching Inception"

# ── Scenario 3: User 1 pauses The Dark Knight at 45 minutes ──────────────────
send POST "/playback/pause" \
    '{"userId":1,"movieId":20,"position_seconds":2700}' \
    "User 1 pauses at 45 minutes"

# ── Scenario 4: User 5 starts watching Squid Game ────────────────────────────
send POST "/playback/watch" \
    '{"userId":5,"movieId":2}' \
    "User 5 starts watching Squid Game"

# ── Scenario 5: User 1 resumes The Dark Knight ───────────────────────────────
send POST "/playback/resume" \
    '{"userId":1,"movieId":20}' \
    "User 1 resumes The Dark Knight"

# ── Scenario 6: User 7 watches Parasite ──────────────────────────────────────
send POST "/playback/watch" \
    '{"userId":7,"movieId":22}' \
    "User 7 starts watching Parasite"

# ── Scenario 7: User 5 likes Squid Game ──────────────────────────────────────
send POST "/interactions/like" \
    '{"userId":5,"movieId":2}' \
    "User 5 likes Squid Game"

# ── Scenario 8: User 3 rates Inception ───────────────────────────────────────
send POST "/interactions/rate" \
    '{"userId":3,"movieId":21,"rating":4.5}' \
    "User 3 rates Inception 4.5/5"

# ── Scenario 9: User 7 rates Parasite ────────────────────────────────────────
send POST "/interactions/rate" \
    '{"userId":7,"movieId":22,"rating":5.0}' \
    "User 7 rates Parasite 5.0/5"

# ── Scenario 10: User 10 searches for Batman ─────────────────────────────────
send POST "/interactions/search" \
    '{"userId":10,"query":"Batman"}' \
    "User 10 searches for Batman"

# ── Scenario 11: User 1 stops The Dark Knight after 90 minutes ───────────────
send POST "/playback/stop" \
    '{"userId":1,"movieId":20,"watched_seconds":5400}' \
    "User 1 stops after 90 minutes"

# ── Scenario 12: User 10 searches for Korean thrillers ───────────────────────
send POST "/interactions/search" \
    '{"userId":10,"query":"Korean thriller"}' \
    "User 10 searches Korean thriller"

# ── Scenario 13: User 5 likes Parasite too ───────────────────────────────────
send POST "/interactions/like" \
    '{"userId":5,"movieId":22}' \
    "User 5 also likes Parasite"

# ── Scenario 14: User 14 uses customerId alias ────────────────────────────────
send POST "/playback/watch" \
    '{"customerId":14,"movieId":35}' \
    "User 14 (customerId alias) watches Avengers: Endgame"

echo -e "${CYAN}============================================================${RESET}"
echo -e "${CYAN}  ✅ All test events sent!${RESET}"
echo -e "${CYAN}  Check Flink TaskManager logs for graph output:${RESET}"
echo -e "${CYAN}  docker logs -f flink-taskmanager${RESET}"
echo -e "${CYAN}============================================================${RESET}"
echo ""
