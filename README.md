# Real-Time Streaming Lakehouse

A production-shaped data pipeline: live Coinbase crypto trades stream through Kafka → Spark Structured Streaming → Apache Iceberg (MinIO) → dbt transforms → Dagster orchestration + Great Expectations quality gates → Grafana dashboards.

Everything runs locally with a single `docker compose up`.

---

## Architecture

```
 Coinbase WebSocket
 (BTC-USD · ETH-USD · SOL-USD)
        │
        ▼
 ┌─────────────┐   Prometheus /metrics (port 8000)
 │  Producer   │──────────────────────────────────► Grafana
 │  (Python)   │
 └──────┬──────┘
        │ Kafka topic: coinbase.trades
        ▼
 ┌─────────────┐
 │    Kafka    │  KRaft, 3 partitions, 24h retention
 └──────┬──────┘
        │ micro-batch every 30s
        ▼
 ┌─────────────┐
 │    Spark    │  Structured Streaming
 │  (PySpark)  │  dedupe · watermark · write Parquet
 └──────┬──────┘
        │ s3a://lakehouse/warehouse/raw/trades/
        ▼
 ┌─────────────┐
 │    MinIO    │  S3-compatible object store
 │  (Iceberg)  │  Parquet files + Iceberg catalog
 └──────┬──────┘
        │ httpfs + DuckDB
        ▼
 ┌────────────────────────────────────────────────┐
 │  Dagster  (every 5 minutes)                    │
 │                                                │
 │  dbt build:                                    │
 │    stg_trades  → fct_trades                    │
 │                → ohlcv_1m (1-min candles)      │
 │                → vwap_5m  (5-min VWAP)         │
 │                                                │
 │  Great Expectations check on stg_trades        │
 │    bad rows → trades_rejected (DuckDB)         │
 └──────┬─────────────────────────────────────────┘
        │
        ▼
 ┌─────────────┐    ┌──────────────────┐
 │   DuckDB    │    │ Metrics Exporter │──► Prometheus ──► Grafana
 │ (lakehouse  │◄───│ row counts,      │    (scrape)       (dashboards)
 │  .duckdb)   │    │ e2e lag, DQ      │
 └─────────────┘    └──────────────────┘
```

## Tech Stack

| Layer | Tool |
|---|---|
| Producer | Python 3.11 · `websockets` · `confluent-kafka` · `structlog` |
| Broker | Apache Kafka 3.7 (KRaft — no ZooKeeper) |
| Stream processing | Apache Spark 3.5 Structured Streaming (PySpark) |
| Table format | Apache Iceberg (Hadoop catalog) |
| Object storage | MinIO (local S3-compatible → swap for AWS S3 in prod) |
| Transformation | dbt-core 1.8 + dbt-duckdb 1.8 |
| Query engine | DuckDB 1.0 |
| Orchestration | Dagster 1.7 |
| Data quality | dbt schema tests + Great Expectations 0.18 |
| Observability | Prometheus + Grafana 10 |
| Packaging | Docker Compose |

---

## Quickstart

### Prerequisites
- Docker Desktop ≥ 24 with Compose v2
- `make`

### 1. Clone and configure
```bash
git clone <repo-url> streaming-lakehouse
cd streaming-lakehouse
cp .env.example .env        # defaults work out of the box
```

### 2. Start everything
```bash
make up
```

First start downloads images and builds the Spark JAR cache (~5 min). Subsequent starts take ~30s.

### 3. Open the UIs

| Service | URL | Credentials |
|---|---|---|
| Kafka UI | http://localhost:8080 | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Dagster | http://localhost:3001 | — |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | — |
| Producer metrics | http://localhost:8000/metrics | — |
| Lakehouse metrics | http://localhost:8001/metrics | — |

### 4. Verify
```bash
make test
```

### 5. Trigger the pipeline manually
In Dagster at http://localhost:3001: **Assets → Materialize all**
(or wait for the `every_5_minutes` schedule to fire automatically)

### 6. Tear down
```bash
make down           # stop containers, keep data
make clean          # full reset including volumes
```

---

## Make Targets

| Target | Description |
|---|---|
| `make up` | Start all services (build if needed) |
| `make down` | Stop containers, keep volumes |
| `make clean` | Stop + remove all volumes |
| `make logs` | Tail all logs (`svc=kafka` to filter one service) |
| `make ps` | Show container status |
| `make test` | Run smoke tests |
| `make consume` | Peek at 10 messages from the trades topic |
| `make spark-logs` | Tail Spark streaming logs |
| `make lint` | Ruff + black check on Python source |

---

## Build Phases

| Phase | Status | What was built |
|---|---|---|
| 0 | ✅ | Skeleton: Kafka + MinIO + Prometheus + Grafana |
| 1 | ✅ | Python producer: Coinbase WebSocket → Kafka |
| 2 | ✅ | Spark Structured Streaming → Iceberg on MinIO |
| 3 | ✅ | dbt: stg_trades → fct_trades, ohlcv_1m, vwap_5m |
| 4 | ✅ | Dagster orchestration, 5-min schedule |
| 5 | ✅ | Great Expectations quality gates + quarantine |
| 6 | ✅ | Metrics exporter, Prometheus scraping, Grafana dashboard |
| 7 | ✅ | Docs, design decisions, smoke tests |

---

## dbt Models

| Model | Materialization | Description |
|---|---|---|
| `stg_trades` | incremental | Reads Parquet from MinIO via DuckDB httpfs. Filters nulls, zero prices. |
| `fct_trades` | incremental | Adds `notional_usd = price × size`, hour/minute bucket columns. |
| `ohlcv_1m` | incremental | 1-minute OHLCV candlestick bars per product using window functions. |
| `vwap_5m` | incremental | 5-minute Volume-Weighted Average Price per product. |

---

## Grafana Dashboard

Open http://localhost:3000 → **Streaming Lakehouse** (auto-provisioned, no setup needed).

| Panel | What it shows |
|---|---|
| Total Events Ingested | Cumulative trades received from Coinbase |
| Ingestion Rate (events/sec) | Rolling 1-minute rate |
| WebSocket Reconnects | WS drops since producer started |
| Kafka Errors | Failed Kafka publish attempts |
| stg_trades / fct_trades / ohlcv_1m / vwap_5m rows | DuckDB table sizes over time |
| End-to-End Lag avg + p95 | Seconds from Coinbase trade → DuckDB row |
| Data Freshness | Seconds since the most recent trade arrived |
| DQ Rejected Rows | Rows quarantined by Great Expectations |
| Rows by Product | Per-symbol breakdown (BTC-USD, ETH-USD, SOL-USD) |

---

## Design Decisions

### Why Kafka instead of writing directly to MinIO?
Kafka decouples the Coinbase WebSocket from Spark. If Spark restarts, Kafka holds all events
for 24 hours and Spark replays from its last committed offset. Without Kafka, any Spark
downtime means lost trades.

### Why Iceberg over Delta Lake or Hudi?
Iceberg has the broadest multi-engine support — the same Parquet files can be queried by Spark
(write), DuckDB (analytics), and Trino or Athena (cloud) without conversion. Delta Lake ties
you to the Databricks ecosystem; Hudi has a heavier operational footprint.

### Why deduplicate on `trade_id`?
Coinbase occasionally sends duplicate `matches` events, especially around WebSocket reconnects.
Spark's `dropDuplicates(["trade_id"])` with a 10-minute watermark prevents double-counting in
all downstream models.

### Why identity partitions only (no `days(traded_at)`)?
The Iceberg Hadoop catalog doesn't support time-based partition transforms (`hours()`, `days()`)
for streaming writes — Spark raises `"Transform hours is not currently supported"`. The fix is
a computed `trade_date DATE` column with an identity partition, giving the same file layout.

### Why DuckDB instead of a running query engine?
For a local single-node project DuckDB is ideal — it's an embedded library (no server), reads
Parquet directly from MinIO via `httpfs`, and handles hundreds of millions of rows. In
production you'd point Trino or Athena at the same S3 path.

### Why Dagster over Airflow?
Dagster's Software-Defined Asset model tracks *what data exists* rather than *what ran*.
Asset lineage (`stg_trades → fct_trades`) is first-class, partial re-materialisation is trivial,
and data quality checks attach directly to assets. Dagster also has a lighter local footprint.

### Batch vs stream boundary
The pipeline is intentionally hybrid:
- **True streaming** (sub-second): Coinbase → Kafka (buffering only)
- **Micro-batch** (30s): Kafka → Spark → Iceberg (processing + dedup)
- **Scheduled batch** (5min): Iceberg → dbt → DuckDB (transforms + quality)

This matches real production architectures where the raw layer streams but analytics runs on
a schedule to amortize transformation cost.

---

## Port Reference

| Port | Service |
|---|---|
| 9092 | Kafka broker |
| 8080 | Kafka UI |
| 9000 | MinIO S3 API |
| 9001 | MinIO Console |
| 9090 | Prometheus |
| 3000 | Grafana |
| 3001 | Dagster webserver |
| 8000 | Producer `/metrics` |
| 8001 | Lakehouse metrics exporter `/metrics` |
