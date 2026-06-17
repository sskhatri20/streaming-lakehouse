#!/usr/bin/env bash
# Phase 1 smoke test — verifies the producer is running and events land in Kafka.
set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; NC='\033[0m'
pass() { echo -e "${GREEN}[PASS]${NC} $1"; }
fail() { echo -e "${RED}[FAIL]${NC} $1"; exit 1; }

echo "=== Phase 1 smoke test ==="

# 1. Producer container is running
echo "→ Checking producer container..."
STATUS=$(docker compose ps --format json producer 2>/dev/null | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('State',''))" 2>/dev/null || echo "missing")
if [[ "$STATUS" == "running" ]]; then
  pass "Producer container is running"
else
  fail "Producer container not running (status: $STATUS) — run 'make seed' first"
fi

# 2. /metrics endpoint reachable and returns events counter
echo "→ Checking /metrics endpoint..."
METRICS=$(curl -sf http://localhost:8000/metrics 2>/dev/null || echo "")
if echo "$METRICS" | grep -q "producer_events_total"; then
  pass "/metrics endpoint exposes producer_events_total"
else
  fail "/metrics endpoint not returning expected metrics"
fi

# 3. Kafka topic 'trades' exists
echo "→ Checking Kafka topic 'trades'..."
if docker compose exec -T kafka kafka-topics \
     --bootstrap-server localhost:9092 --list 2>/dev/null | grep -q "trades"; then
  pass "Kafka topic 'trades' exists"
else
  fail "Kafka topic 'trades' not found — producer may not have connected yet (wait 10s and retry)"
fi

# 4. At least one message in the trades topic
echo "→ Checking for messages in 'trades' topic..."
MSG_COUNT=$(docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic trades \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 8000 2>/dev/null | wc -l | tr -d ' ')
if [[ "$MSG_COUNT" -ge 1 ]]; then
  pass "Messages found in trades topic (count ≥ 1)"
else
  fail "No messages in trades topic — producer may not be publishing yet"
fi

# 5. Reconnect counter exists in metrics
echo "→ Checking reconnect metric..."
if echo "$METRICS" | grep -q "producer_reconnects_total"; then
  pass "Reconnect metric present"
else
  fail "producer_reconnects_total missing from /metrics"
fi

echo ""
echo "=== All Phase 1 checks passed ==="
