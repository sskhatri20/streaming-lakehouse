#!/usr/bin/env bash
# Phase 0 smoke test — verifies Kafka and MinIO are reachable and healthy.
set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; NC='\033[0m'
pass() { echo -e "${GREEN}[PASS]${NC} $1"; }
fail() { echo -e "${RED}[FAIL]${NC} $1"; exit 1; }

echo "=== Phase 0 smoke test ==="

# 1. Kafka: list topics (requires broker to be up and healthy)
echo "→ Checking Kafka..."
if docker compose exec -T kafka kafka-topics \
     --bootstrap-server localhost:9092 --list &>/dev/null; then
  pass "Kafka broker is reachable"
else
  fail "Kafka broker not reachable — is 'make up' running?"
fi

# 2. MinIO: S3 API health check
echo "→ Checking MinIO S3 API..."
if curl -sf http://localhost:9000/minio/health/live &>/dev/null; then
  pass "MinIO S3 API is healthy (port 9000)"
else
  fail "MinIO S3 API not healthy — check 'docker compose ps minio'"
fi

# 3. MinIO Console
echo "→ Checking MinIO Console..."
if curl -sf http://localhost:9001 &>/dev/null; then
  pass "MinIO Console is reachable (port 9001)"
else
  fail "MinIO Console not reachable"
fi

# 4. Kafka UI
echo "→ Checking Kafka UI..."
if curl -sf http://localhost:8080/actuator/health &>/dev/null; then
  pass "Kafka UI is reachable (port 8080)"
else
  fail "Kafka UI not reachable — may still be starting, wait 30s and retry"
fi

# 5. Prometheus
echo "→ Checking Prometheus..."
if curl -sf http://localhost:9090/-/ready &>/dev/null; then
  pass "Prometheus is ready (port 9090)"
else
  fail "Prometheus not ready"
fi

# 6. Grafana
echo "→ Checking Grafana..."
if curl -sf http://localhost:3000/api/health &>/dev/null; then
  pass "Grafana is healthy (port 3000)"
else
  fail "Grafana not healthy"
fi

echo ""
echo "=== All Phase 0 checks passed ==="
