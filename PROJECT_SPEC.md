# Real-Time Streaming Lakehouse — Build Spec

> Hand this file to Claude Code. It is the source of truth for what to build.
> Build in phases, in order. Do not skip ahead. After each phase, stop, run it,
> and confirm it works before starting the next phase.

---

## 1. Goal

Build a production-shaped data pipeline that ingests a live high-volume market-data
stream, processes it in near-real-time, lands it in a lakehouse table format, models it
with dbt, orchestrates the whole thing, and enforces data-quality checks — all runnable
locally via Docker Compose, and structured so it can later deploy to AWS.

This is a portfolio/resume project. Code quality, clear README, and a working
`docker compose up` matter as much as the features. Optimize for "a reviewer can clone
this and run it in 5 minutes."

## 2. What this demonstrates (keep these capabilities visible in the code)

- Streaming ingestion at thousands of events/sec (Kafka)
- Stream processing (Spark Structured Streaming)
- Lakehouse table format with schema evolution and time travel (Apache Iceberg)
- Object storage as the data lake (MinIO locally → S3 in cloud)
- Analytics-engineering transformations (dbt: raw → staging → marts)
- Orchestration with retries and backfill (Dagster)
- Data quality gating each load (Great Expectations or dbt tests)
- Observability (Prometheus + Grafana: throughput, lag, error rate)

## 3. Data source

Use the **Coinbase Exchange WebSocket feed** — free, no API key, genuinely high volume.

- WS endpoint: `wss://ws-feed.exchange.coinbase.com`
- Subscribe to the `matches` channel for a set of products (e.g. `BTC-USD`, `ETH-USD`,
  `SOL-USD`). Each match is a completed trade: price, size, side, timestamp, trade_id.
- This produces a continuous stream of thousands of events/min, more under volatility —
  enough to make throughput numbers real.

Fallback if Coinbase is unavailable in the dev environment: Binance combined trade
stream (`wss://stream.binance.com:9443/stream`) has an equivalent schema. Keep the
producer pluggable so the source can be swapped.

## 4. Architecture

```
 Coinbase WS ──► Producer ──► Kafka ──► Spark Structured ──► Iceberg tables
 (trades)        (Python)     (topic:   Streaming           (on MinIO/S3,
                              trades)   (parse, clean,        Parquet)
                                        dedupe by trade_id)        │
                                                                   ▼
                                                              dbt models
                                                          (staging → marts)
                                                                   │
                                                                   ▼
                                                          DuckDB / Trino query
                                                                   │
 Dagster orchestrates batch dbt runs + backfills            Grafana dashboards
 Great Expectations / dbt tests gate each load              (Prometheus metrics)
```

## 5. Tech stack (pin versions in code)

| Layer | Choice | Notes |
|---|---|---|
| Producer | Python 3.11, `websockets`, `confluent-kafka` | Async WS client → Kafka |
| Broker | Apache Kafka (KRaft mode, no ZooKeeper) | Single broker locally |
| Stream processing | Apache Spark 3.5 Structured Streaming (PySpark) | Reads Kafka, writes Iceberg |
| Table format | Apache Iceberg | Schema evolution, partitioning, time travel |
| Storage | MinIO locally (S3-compatible) → AWS S3 in cloud | Same code, swap endpoint |
| Catalog | Iceberg REST catalog (or JDBC/Nessie) | Keep pluggable |
| Transform | dbt-core + dbt-duckdb (or dbt-trino) | staging → marts |
| Query | DuckDB (local), optionally Trino | Reads Iceberg/Parquet |
| Orchestration | Dagster | Assets for dbt + scheduled batch + backfill |
| Data quality | dbt tests + Great Expectations | Quarantine bad rows |
| Observability | Prometheus + Grafana | Producer + Spark metrics |
| Packaging | Docker Compose | One command to run everything |

Keep all of this behind `docker compose up`. Use a `Makefile` for common commands
(`make up`, `make seed`, `make dbt`, `make test`, `make down`).

## 6. Repository structure (target)

```
streaming-lakehouse/
├── README.md                  # architecture diagram, quickstart, screenshots
├── CLAUDE.md                  # generate this: house rules, how to run, conventions
├── Makefile
├── docker-compose.yml
├── .env.example
├── producer/
│   ├── main.py                # WS → Kafka, async, reconnect/backoff
│   ├── config.py
│   └── requirements.txt
├── spark/
│   ├── stream_to_iceberg.py   # Structured Streaming job: Kafka → Iceberg
│   └── conf/
├── warehouse/
│   └── dbt/
│       ├── models/staging/    # stg_trades: typed, cleaned
│       ├── models/marts/      # fct_trades, ohlcv_1m, vwap by product
│       ├── tests/             # schema + custom data tests
│       └── dbt_project.yml
├── orchestration/
│   └── dagster/               # assets, schedules, backfill jobs
├── quality/
│   └── great_expectations/    # expectation suites + checkpoint
├── observability/
│   ├── prometheus/
│   └── grafana/               # provisioned dashboards as JSON
└── scripts/                   # helper scripts, smoke tests
```

## 7. Build phases — DO THESE IN ORDER

**Phase 0 — Skeleton.** Create the repo structure, `docker-compose.yml` with Kafka
(KRaft) + MinIO + their UIs, a `Makefile`, `.env.example`, and a README stub. Verify
Kafka and MinIO come up healthy. Generate a `CLAUDE.md` capturing run commands and
conventions.

**Phase 1 — Ingestion.** Build the Python producer: async Coinbase WS client subscribing
to `matches`, publishing JSON to Kafka topic `trades`. Add reconnect with exponential
backoff, graceful shutdown, and a `/metrics` endpoint exposing events/sec and reconnects.
Verify messages land in Kafka (console consumer or UI).

**Phase 2 — Stream to lakehouse.** Spark Structured Streaming job reading `trades` from
Kafka, parsing/typing fields, deduplicating by `trade_id` (watermark + dropDuplicates),
and writing to an Iceberg table `lake.raw.trades` on MinIO, partitioned by
`product_id` and hour. Verify rows queryable via DuckDB/Spark SQL and that schema
evolution works (add a column, confirm no break).

**Phase 3 — Transform (dbt).** dbt project over the Iceberg/Parquet data:
`stg_trades` (typed, cleaned, dedup-confirmed) → marts `fct_trades`, `ohlcv_1m`
(1-minute open/high/low/close/volume per product), `vwap_5m`. Use incremental
materialization for the marts. Add dbt schema tests (not_null, unique on grain,
accepted_values for side).

**Phase 4 — Orchestration.** Wrap dbt as Dagster assets. Add a schedule that runs the
batch transforms every N minutes, retry policy, and a backfill job over a historical
window. Verify a run executes and a backfill reprocesses a chosen window.

**Phase 5 — Data quality.** Great Expectations suite on `stg_trades` (price > 0, size > 0,
timestamp not null/future, product in allowed set). Wire a checkpoint into the Dagster
graph so a failed expectation quarantines bad rows (to a `lake.raw.trades_rejected`
table) and the run surfaces the failure instead of silently passing.

**Phase 6 — Observability.** Prometheus scraping producer + Spark metrics; Grafana
dashboards (provisioned as JSON) for ingestion throughput, end-to-end lag, Iceberg row
counts over time, and DQ failures. Commit the dashboard JSON so it loads on `up`.

**Phase 7 — Docs + polish.** Finalize README with the architecture diagram, a 5-minute
quickstart, screenshots of Grafana, and a short "design decisions" section
(why Iceberg, why dedupe on trade_id, batch vs stream boundary). This section is what
you talk through in interviews.

**Phase 8 — Cloud deploy (later, optional).** See section 9.

## 8. Conventions

- Python: type hints, `ruff` + `black`, `pydantic` for config, structured logging.
- Make every external endpoint (Kafka brokers, S3 endpoint, WS URL) configurable via env.
- No secrets committed. `.env.example` documents every variable.
- Each phase ends with a smoke test under `scripts/` that proves it works.
- Commit per phase with a clear message.

## 9. Cloud deployment (Phase 8 — do not start until local works end-to-end)

Keep the local/cloud difference to configuration only:
- MinIO → S3 (just change endpoint + credentials).
- Kafka → MSK (or Redpanda Cloud / Confluent Cloud free tier).
- Spark job → EMR Serverless or a containerized Spark on ECS Fargate.
- Dagster → Dagster Cloud (serverless free tier) or ECS.
- Provide Terraform under `infra/` for S3 bucket, IAM, and MSK/EMR Serverless.
- Document a teardown step so it costs ~$0 when idle. **Watch cost: streaming infra
  bills continuously. Default to stopping/destroying after testing.**

## 10. Metrics to capture for the resume (instrument and record real numbers)

While running under load, measure and write down:
- Sustained events/sec ingested (peak and steady).
- End-to-end lag: WS receipt → queryable in Iceberg (p50/p95 seconds).
- dbt full-refresh runtime vs incremental runtime (the before/after line).
- Total rows processed over a 24h run.
- Number of DQ tests enforced and rows quarantined.

Use the **real** measured values in resume bullets — not estimates.

---

## Instructions to the building agent (Claude Code)

1. Read this entire file first. Then propose a short plan and the Phase 0 file list before
   writing code.
2. Build one phase at a time. After each phase: run it, show me how to verify it, and wait.
3. Prefer the simplest thing that works over cleverness. This is a portfolio repo.
4. Generate and maintain a `CLAUDE.md` with run commands and decisions as you go.
5. If a component is flaky in Docker locally (Spark + Iceberg can be finicky), tell me the
   tradeoff and propose the lighter alternative rather than silently swapping.
