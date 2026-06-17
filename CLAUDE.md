# CLAUDE.md — Streaming Lakehouse

House rules and conventions for Claude Code working in this repo.

---

## How to run

```bash
cp .env.example .env   # once
make up                # start all services (~30s for health checks)
make test              # run smoke tests for the current phase
make down              # stop (keep data)
make clean             # nuke volumes and start fresh
```

## Phase status

| Phase | Done? |
|---|---|
| 0 – Skeleton (Kafka + MinIO + observability) | ✅ |
| 1 – Python producer | ✅ |
| 2 – Spark → Iceberg | ✅ |
| 3 – dbt transforms | ✅ |
| 4 – Dagster orchestration | ✅ |
| 5 – Great Expectations | ✅ |
| 6 – Prometheus / Grafana | ✅ |
| 7 – Docs + polish | ✅ |

## Conventions

- **Python**: type hints everywhere, `ruff` + `black`, `pydantic` for config/settings, `structlog` for JSON logs.
- **Config**: every external endpoint (Kafka, MinIO, WS URL) is an env var. See `.env.example`.
- **No secrets committed** — `.env` is gitignored; `.env.example` documents all vars.
- **Each phase ends with a smoke test** under `scripts/smoke_test_phaseN.sh`.
- **Commit per phase** with message `phase N: <short description>`.
- **Placeholders** — files marked `# placeholder — implemented in Phase N` are stubs; fill them in that phase only.

## Decisions log

| Decision | Reason |
|---|---|
| Kafka KRaft (no ZooKeeper) | Simpler single-node setup; KRaft is stable in Kafka 3.7 |
| bitnami/kafka:3.7.0 | Well-maintained, KRaft support, easy env-var config |
| MinIO RELEASE.2024-04-06 | Stable S3-compatible local store; same API as AWS S3 |
| Iceberg over Delta/Hudi | Better multi-engine support (Spark + DuckDB + Trino); REST catalog portable |
| dbt-duckdb | Fast local execution without a running query engine |
| Dagster over Airflow | Native asset model fits incremental dbt patterns; lighter local footprint |

## Port map

| Port | Service |
|---|---|
| 9092 | Kafka broker |
| 8080 | Kafka UI |
| 9000 | MinIO S3 API |
| 9001 | MinIO Console |
| 9090 | Prometheus |
| 3000 | Grafana |
| 3001 | Dagster webserver |
| 8000 | Producer /metrics |
| 8001 | Lakehouse metrics exporter /metrics |

## Adding a new phase

1. Fill in the placeholder files for that phase.
2. Add the service to `docker-compose.yml` if needed.
3. Add a `scripts/smoke_test_phaseN.sh`.
4. Update the phase status table in this file and `README.md`.
5. Commit: `git commit -m "phase N: ..."`.
