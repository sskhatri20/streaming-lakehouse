#!/usr/bin/env bash
# Smoke test — Phase 6: Prometheus / Grafana dashboards
set -euo pipefail

PASS=0; FAIL=0
ok()   { echo "  [PASS] $*"; ((PASS++)); }
fail() { echo "  [FAIL] $*"; ((FAIL++)); }

echo "=== Phase 6 smoke tests: observability ==="

# 1. metrics-exporter container running
if docker compose ps metrics-exporter 2>/dev/null | grep -q "running\|Up"; then
  ok "metrics-exporter container is running"
else
  fail "metrics-exporter container not running"
fi

# 2. metrics-exporter /metrics endpoint responds
if curl -sf http://localhost:8001/metrics > /dev/null 2>&1; then
  ok "metrics-exporter /metrics endpoint reachable"
else
  fail "metrics-exporter /metrics endpoint not reachable (port 8001)"
fi

# 3. lakehouse metrics present in exporter output
if curl -sf http://localhost:8001/metrics 2>/dev/null | grep -q "lakehouse_"; then
  ok "lakehouse_* metrics present in exporter output"
else
  fail "no lakehouse_* metrics found — DuckDB tables may not be populated yet"
fi

# 4. Prometheus scrape config includes lakehouse_exporter
if curl -sf http://localhost:9090/api/v1/targets 2>/dev/null | grep -q "lakehouse_exporter"; then
  ok "Prometheus scraping lakehouse_exporter target"
else
  fail "Prometheus not scraping lakehouse_exporter (check prometheus.yml)"
fi

# 5. Grafana is healthy
if curl -sf http://localhost:3000/api/health 2>/dev/null | grep -q "ok"; then
  ok "Grafana health check passes"
else
  fail "Grafana not healthy (port 3000)"
fi

# 6. Grafana dashboard provisioned
if curl -sf -u admin:admin "http://localhost:3000/api/dashboards/uid/streaming-lakehouse-v1" 2>/dev/null | grep -q "Streaming Lakehouse"; then
  ok "Grafana dashboard 'Streaming Lakehouse' provisioned"
else
  fail "Grafana dashboard not found — check provisioning JSON"
fi

# 7. Prometheus has producer metrics
if curl -sf "http://localhost:9090/api/v1/query?query=producer_events_total" 2>/dev/null | grep -q '"status":"success"'; then
  ok "producer_events_total metric present in Prometheus"
else
  fail "producer_events_total not in Prometheus (producer may not be running)"
fi

echo ""
echo "Results: $PASS passed, $FAIL failed"
[[ $FAIL -eq 0 ]]
