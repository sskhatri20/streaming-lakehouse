#!/usr/bin/env bash
# Phases 3-5 smoke test: Dagster reachable, dbt models defined, GE wired.
set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
pass() { echo -e "${GREEN}[PASS]${NC} $1"; }
fail() { echo -e "${RED}[FAIL]${NC} $1"; exit 1; }
warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }

echo "=== Phases 3-5 smoke test ==="

# 1. Dagster webserver is healthy
echo "→ Checking Dagster webserver..."
if curl -sf http://localhost:3001/server_info &>/dev/null; then
  pass "Dagster webserver is reachable (port 3001)"
else
  fail "Dagster webserver not reachable — check 'docker compose logs dagster-webserver'"
fi

# 2. Dagster daemon is running
echo "→ Checking Dagster daemon..."
STATUS=$(docker compose ps --format json dagster-daemon 2>/dev/null \
  | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('State',''))" 2>/dev/null || echo "missing")
if [[ "$STATUS" == "running" ]]; then
  pass "Dagster daemon is running"
else
  fail "Dagster daemon not running (status: $STATUS)"
fi

# 3. dbt models exist (check SQL files)
echo "→ Checking dbt model files..."
MODELS=(
  "warehouse/dbt/models/staging/stg_trades.sql"
  "warehouse/dbt/models/marts/fct_trades.sql"
  "warehouse/dbt/models/marts/ohlcv_1m.sql"
  "warehouse/dbt/models/marts/vwap_5m.sql"
)
for f in "${MODELS[@]}"; do
  if [[ -f "$f" ]]; then
    pass "Found $f"
  else
    fail "Missing $f"
  fi
done

# 4. GE validation module exists
echo "→ Checking GE module..."
if [[ -f "orchestration/dagster/gx_validate.py" ]]; then
  pass "GE validation module present"
else
  fail "orchestration/dagster/gx_validate.py missing"
fi

# 5. Schedule is registered in Dagster (via API)
echo "→ Checking Dagster schedule via API..."
SCHEDULES=$(curl -sf -X POST http://localhost:3001/graphql \
  -H "Content-Type: application/json" \
  -d '{"query":"{ schedulesOrError { ... on Schedules { results { name } } } }"}' 2>/dev/null \
  | python3 -c "import sys,json; d=json.load(sys.stdin); \
    r=d.get('data',{}).get('schedulesOrError',{}).get('results',[]); \
    print([s['name'] for s in r])" 2>/dev/null || echo "[]")
if echo "$SCHEDULES" | grep -q "every_5_minutes"; then
  pass "Schedule 'every_5_minutes' registered in Dagster"
else
  warn "Schedule not yet visible via API — Dagster may still be loading definitions"
fi

echo ""
echo "=== Phases 3-5 checks done ==="
echo "  Dagster UI: http://localhost:3001"
echo "  Trigger a manual run: Dagster UI → Assets → Materialize All"
echo "  Or run dbt directly: docker compose run --rm dbt-run"
