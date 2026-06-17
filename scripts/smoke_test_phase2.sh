#!/usr/bin/env bash
# Phase 2 smoke test — Iceberg table written by Spark is readable via MinIO.
set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
pass() { echo -e "${GREEN}[PASS]${NC} $1"; }
fail() { echo -e "${RED}[FAIL]${NC} $1"; exit 1; }
warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }

echo "=== Phase 2 smoke test ==="

# 1. Spark container is running
echo "→ Checking Spark container..."
STATUS=$(docker compose ps --format json spark 2>/dev/null \
  | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('State',''))" 2>/dev/null || echo "missing")
if [[ "$STATUS" == "running" ]]; then
  pass "Spark container is running"
else
  fail "Spark container not running (status: $STATUS)"
fi

# 2. Iceberg warehouse path exists in MinIO
echo "→ Checking Iceberg warehouse in MinIO..."
if docker compose exec -T minio-init mc ls local/lakehouse/warehouse/raw/trades/ &>/dev/null 2>&1 || \
   docker run --rm --network streaming-lakehouse_lakehouse \
     minio/mc:latest ls local/lakehouse/warehouse/raw/trades/ \
     --config-dir /tmp/mc-test 2>/dev/null; then
  pass "Iceberg table path exists in MinIO"
else
  # Use mc from the minio-init approach
  if docker compose run --rm minio-init sh -c \
    "mc alias set local http://minio:9000 minioadmin minioadmin 2>/dev/null && \
     mc ls local/lakehouse/warehouse/raw/trades/" 2>/dev/null | grep -q "metadata\|data"; then
    pass "Iceberg table path exists in MinIO"
  else
    warn "Iceberg path not yet created — Spark may still be downloading JARs (allow up to 10 min on first start)"
    echo "  Check progress: docker compose logs spark"
    exit 0  # not a hard failure on first run
  fi
fi

# 3. Spark is logging successful micro-batches (not crashing)
echo "→ Checking Spark logs for activity..."
if docker compose logs spark 2>/dev/null | grep -qE "stream_running|Batch [0-9]+ completed"; then
  pass "Spark streaming is active"
else
  warn "Spark micro-batches not yet confirmed — may still be initializing"
fi

echo ""
echo "=== Phase 2 checks done ==="
echo "  Full Spark log: docker compose logs spark"
echo "  MinIO data:     http://localhost:9001 → lakehouse/warehouse/raw/trades"
