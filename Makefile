.PHONY: up down logs seed dbt test lint clean help

# Load .env if present
ifneq (,$(wildcard .env))
  include .env
  export
endif

COMPOSE = docker compose
KAFKA_BROKER ?= kafka:9092
KAFKA_TOPIC  ?= trades

## ── Cluster lifecycle ────────────────────────────────────────────────────────

up:          ## Start all services
	$(COMPOSE) up -d --build
	@echo ""
	@echo "  Kafka UI  →  http://localhost:8080"
	@echo "  MinIO     →  http://localhost:9001  (minioadmin / minioadmin)"
	@echo "  Grafana   →  http://localhost:3000  (admin / admin)"
	@echo "  Prometheus→  http://localhost:9090"

down:        ## Stop and remove containers (keeps volumes)
	$(COMPOSE) down

clean:       ## Stop and remove containers + volumes (full reset)
	$(COMPOSE) down -v --remove-orphans

logs:        ## Tail logs for all services (or: make logs svc=kafka)
	$(COMPOSE) logs -f $(svc)

ps:          ## Show running containers
	$(COMPOSE) ps

## ── Data operations ──────────────────────────────────────────────────────────

seed:        ## Start the producer (Phase 1)
	$(COMPOSE) up -d producer

dbt:         ## Run dbt transformations (Phase 3)
	$(COMPOSE) run --rm dbt run

dbt-test:    ## Run dbt tests (Phase 3)
	$(COMPOSE) run --rm dbt test

dbt-docs:    ## Serve dbt docs on :8081 (Phase 3)
	$(COMPOSE) run --rm -p 8081:8081 dbt docs generate && \
	$(COMPOSE) run --rm -p 8081:8081 dbt docs serve --port 8081

dagster:     ## Open Dagster UI
	@echo "Dagster UI → http://localhost:3001"

spark-logs:  ## Tail Spark streaming logs
	$(COMPOSE) logs -f spark

## ── Quality & testing ────────────────────────────────────────────────────────

test:        ## Run all smoke tests (phases 0 + 6)
	@bash scripts/smoke_test_phase0.sh
	@bash scripts/smoke_test_phase6.sh

lint:        ## Lint Python (ruff + black check)
	ruff check producer/ spark/ orchestration/
	black --check producer/ spark/ orchestration/

## ── Convenience ──────────────────────────────────────────────────────────────

consume:     ## Peek at messages in the trades topic
	$(COMPOSE) exec kafka kafka-console-consumer \
	  --bootstrap-server localhost:9092 \
	  --topic $(KAFKA_TOPIC) \
	  --from-beginning \
	  --max-messages 10

help:        ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'
