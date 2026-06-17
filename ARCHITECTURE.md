# Streaming Lakehouse — What We Built & How It Works

A real-time data pipeline that ingests live crypto trades from Coinbase, processes them through
multiple layers, and serves analytics — all running locally via Docker.

---

## The Big Picture

```
Coinbase WebSocket
       │  (live trade events: BTC-USD, ETH-USD, SOL-USD)
       ▼
  [ Producer ]  ──────────────────────────────────► Prometheus /metrics
  Python service                                     (event counts, rates)
       │
       │  Kafka topic: coinbase.trades
       ▼
  [  Kafka  ]
  Message broker — buffers events so no data is lost
  if a downstream service is slow or restarting
       │
       ▼
  [  Spark  ]
  Reads from Kafka every 30 seconds,
  deduplicates trades, writes Parquet files to MinIO
       │
       ▼
  [  MinIO  ]  (S3-compatible local object store)
  s3://lakehouse/warehouse/raw/trades/
  Parquet files partitioned by product_id + trade_date
       │
       ▼
  [  dbt  ]  (runs inside Dagster)
  Reads Parquet from MinIO via DuckDB, transforms into:
    • stg_trades     — cleaned, validated rows
    • fct_trades     — enriched fact table (notional USD, time buckets)
    • ohlcv_1m       — 1-minute candlestick bars (Open/High/Low/Close/Volume)
    • vwap_5m        — 5-minute Volume-Weighted Average Price
       │
       ▼
  [ DuckDB ]  (embedded analytics database — a file on disk)
  lakehouse.duckdb  — stores all dbt output tables
       │
       ├──► [ Great Expectations ]  (data quality checks)
       │    Validates stg_trades for nulls, negative prices, bad symbols
       │    Rejects bad rows to a quarantine table
       │
       └──► [ Grafana ]  (dashboards — reads Prometheus metrics)
            Visualises producer throughput and system health

  [ Dagster ]  (orchestrator — the "brain" that runs everything on a schedule)
  Runs the pipeline every 5 minutes:
    1. Trigger dbt build → materialize all 4 models
    2. Run Great Expectations check on stg_trades
    3. Report pass/fail back to Dagster UI
```

---

## Every Service Explained

### Kafka — The Message Bus
**What it is:** A distributed log. Think of it as a durable queue where producers write
messages and consumers read them independently at their own pace.

**What it does here:**
- Receives trade events from the producer (~1–5 events/second per product)
- Stores them in a topic called `coinbase.trades` with 3 partitions
- Retains messages for 24 hours — so if Spark goes down, it can replay from where it left off
- Runs in KRaft mode (no ZooKeeper needed — simpler single-node setup)

**Why not just write directly to MinIO from the producer?**
Kafka decouples the producer from the consumer. If MinIO is slow or Spark is restarting,
Kafka holds the data. Without it, you'd lose trades.

**UI:** `http://localhost:8080` (Kafka UI — browse topics, see messages, consumer lag)

---

### Producer — Live Data Ingestion
**What it is:** A Python async service that connects to the Coinbase WebSocket feed.

**What it does here:**
- Opens a WebSocket connection to Coinbase and subscribes to the `matches` channel
  (a "match" = a completed trade between a buyer and seller)
- Receives events like: `{ trade_id: 123, price: 67432.50, size: 0.001, side: "buy", ... }`
- Serialises each event to JSON and produces it to Kafka topic `coinbase.trades`
- Exposes Prometheus metrics at `http://localhost:8000/metrics`:
  - `producer_events_total` — total trades ingested
  - `producer_events_per_second` — current throughput
  - `producer_reconnects_total` — WebSocket reconnect count
  - `producer_kafka_errors_total` — Kafka publish failures

---

### Spark — Stream Processing
**What it is:** Apache Spark running Structured Streaming — a micro-batch processing engine.

**What it does here:**
- Reads from Kafka topic `coinbase.trades` every 30 seconds (one micro-batch)
- Parses the JSON, applies a 10-minute watermark (handles late-arriving events)
- Deduplicates trades by `trade_id` (Coinbase sometimes sends duplicates)
- Adds a `trade_date` column (derived from timestamp, used for partitioning)
- Writes Parquet files to MinIO at `s3://lakehouse/warehouse/raw/trades/`
  organized by `product_id=BTC-USD/trade_date=2024-06-15/`
- Maintains a checkpoint in MinIO so it knows exactly which Kafka offsets it has processed

**Why Parquet?** It's a columnar file format — extremely fast for analytical queries
(reading 1 column from 1M rows doesn't touch the other columns at all).

**Why Iceberg table format?** Apache Iceberg sits on top of Parquet and adds:
- A catalog (metadata layer) so you can `SELECT * FROM lake.raw.trades` like a SQL table
- ACID transactions — no partial writes visible to readers
- Schema evolution — add columns without rewriting all files

---

### MinIO — Object Storage
**What it is:** An open-source, S3-compatible object store. Identical API to AWS S3 but
runs locally in Docker.

**What it does here:**
- Stores all the raw Parquet files written by Spark
- Stores Iceberg table metadata (snapshots, manifests)
- Stores Spark streaming checkpoints
- Everything in bucket `lakehouse`

**UI:** `http://localhost:9001` (MinIO Console — browse files, credentials: minioadmin/minioadmin)

---

### dbt — Data Transformation
**What it is:** "Data Build Tool" — a SQL-first transformation framework. You write SELECT
statements and dbt handles materializing them as tables/views, tracking dependencies,
running tests, and generating docs.

**The mental model:** dbt is like `make` for SQL. Each `.sql` file is a model. dbt figures
out the dependency order (staging → marts) and runs them in the right sequence.

**What it does here — the 4 models:**

#### `stg_trades` (staging layer)
```
Source: Parquet files in MinIO
Output: DuckDB table stg_trades

Transformations:
- Reads raw Parquet via DuckDB's httpfs extension (DuckDB can query S3 directly)
- Filters out rows where price ≤ 0 or size ≤ 0 or trade_id is null
- Incremental: only reads Parquet files newer than the last run (fast)
```

#### `fct_trades` (fact table)
```
Source: stg_trades
Output: DuckDB table fct_trades

Adds:
- notional_usd = price × size  (the USD value of each trade)
- traded_hour, traded_minute   (time bucket columns for fast GROUP BY)
Incremental by ingest_time
```

#### `ohlcv_1m` (1-minute candlesticks)
```
Source: stg_trades
Output: DuckDB table ohlcv_1m

For each (product_id, 1-minute window):
- open   = first price in the window
- high   = max price
- low    = min price
- close  = last price
- volume = sum of sizes traded
- volume_usd = sum of (price × size)
- trade_count = number of trades

This is the standard "candlestick" chart used in every trading platform.
```

#### `vwap_5m` (5-minute VWAP)
```
Source: stg_trades
Output: DuckDB table vwap_5m

VWAP = Volume-Weighted Average Price
     = SUM(price × size) / SUM(size)

A better "average price" than a simple mean — large trades are weighted more heavily.
Used by institutional traders to benchmark execution quality.
Computed per (product_id, 5-minute window).
```

---

### DuckDB — The Analytics Database
**What it is:** An embedded, in-process analytical database. No server needed — it's a
`.duckdb` file, like SQLite but for analytics (columnar, vectorized, fast).

**What it does here:**
- Stores all dbt output tables (stg_trades, fct_trades, ohlcv_1m, vwap_5m)
- Also used by dbt itself as the query engine when running models
- DuckDB can directly query Parquet files on MinIO via its `httpfs` extension —
  no need to copy data locally first
- Shared between dbt (writes) and Great Expectations (reads) via a Docker volume

**Why DuckDB instead of a real database?**
For a local portfolio project it's perfect — no infra, instant startup, handles hundreds
of millions of rows, and natively reads Parquet/Iceberg. In production you'd replace
this with Trino or Athena pointing at the same Parquet files in S3.

---

### Dagster — The Orchestrator
**What it is:** A data orchestration platform with a native "asset" model. Think of it as
a smarter, more observable alternative to Apache Airflow.

**The key concept — Software-Defined Assets (SDAs):**
Instead of defining *tasks* ("run this script"), Dagster defines *assets* ("this table
should exist and here's how to produce it"). This means:
- Dagster tracks the lineage: `stg_trades → fct_trades → ohlcv_1m`
- You can see which assets are fresh vs stale
- You can materialize individual assets on demand
- Asset checks (like GE validation) are first-class citizens tied to the asset

**What it does here:**
- Runs the full pipeline every 5 minutes via the `every_5_minutes` schedule
- Step 1: `lakehouse_dbt_assets` — runs `dbt build` (all 4 models + schema tests)
- Step 2: `gx_stg_trades_quality` — runs Great Expectations validation on stg_trades
- Shows pass/fail, compute logs, and asset materialisation history in the UI

**UI:** `http://localhost:3001`
- **Assets** tab — see all 4 dbt models as assets with lineage graph
- **Runs** tab — history of every pipeline execution with logs
- **Schedules** tab — enable/disable the 5-minute schedule

---

### Great Expectations — Data Quality
**What it is:** A Python library for defining and running data quality checks
("expectations") on dataframes or tables.

**What it does here** (checks on `stg_trades`):
| Check | What it validates |
|---|---|
| `not_null(trade_id)` | Every row has a trade ID |
| `not_null(price)` | Price is never missing |
| `not_null(size)` | Size is never missing |
| `not_null(traded_at)` | Timestamp is never missing |
| `price > 0` | No zero or negative prices |
| `size > 0` | No zero or negative sizes |
| `side in {buy, sell}` | Only valid trade directions |
| `product_id in {BTC-USD, ETH-USD, SOL-USD}` | Only expected symbols |
| `traded_at not in future` | Timestamp not more than 5 minutes ahead of now |

Bad rows are written to a `trades_rejected` table in DuckDB for inspection.
The check result (pass/fail + row counts) is reported back to Dagster as an
`AssetCheckResult`.

---

### Prometheus — Metrics Collection
**What it is:** A time-series database that scrapes `/metrics` endpoints on a schedule
and stores the values with timestamps.

**What it does here:**
- Scrapes `http://producer:8000/metrics` every 15 seconds
- Stores all `producer_*` metrics as time series
- Exposes a query API (PromQL) that Grafana uses

**UI:** `http://localhost:9090` (raw Prometheus — useful for testing PromQL queries)

---

### Grafana — Dashboards
**What it is:** A visualization platform that connects to data sources (Prometheus, databases)
and renders dashboards.

**What it does here:**
The dashboard is auto-provisioned at startup (no manual setup needed).

**Panels:**

| Panel | What it shows |
|---|---|
| Events / second | Real-time trade ingestion rate from producer |
| Total events ingested | Cumulative trade count since producer started |
| Kafka reconnects | How many times the producer lost and re-established the WS connection |
| Kafka errors | Failed Kafka publish attempts |

**UI:** `http://localhost:3000` (credentials: admin/admin)

> Note: Grafana only shows *producer* metrics right now (Phase 6 adds dbt/Dagster/Iceberg
> metrics). The panels are live as long as the producer is running.

---

## Port Reference

| URL | Service | What to look at |
|---|---|---|
| `http://localhost:8080` | Kafka UI | Browse `coinbase.trades` topic, see live messages |
| `http://localhost:9001` | MinIO Console | Browse Parquet files in `lakehouse` bucket |
| `http://localhost:9090` | Prometheus | Query `producer_events_total` in the expression bar |
| `http://localhost:3000` | Grafana | Live ingestion dashboard (admin/admin) |
| `http://localhost:3001` | Dagster | Asset graph, run history, schedule control |
| `http://localhost:8000/metrics` | Producer | Raw Prometheus metrics text format |

---

## Data Flow Timeline

```
T+0s    Trade executes on Coinbase exchange
T+0.1s  Producer receives event via WebSocket, publishes to Kafka
T+0.1s  Prometheus records producer_events_total + 1
T+30s   Spark reads Kafka batch, deduplicates, writes Parquet to MinIO
T+5min  Dagster schedule fires:
          → dbt reads new Parquet files, updates stg_trades
          → dbt builds fct_trades, ohlcv_1m, vwap_5m from stg_trades
          → Great Expectations validates stg_trades, quarantines bad rows
          → Dagster records asset materialisation + check result
```

---

## What's Left (Phases 6–7)

**Phase 6 — Richer Grafana dashboards:**
- End-to-end lag (time from Coinbase trade to DuckDB row)
- Iceberg file count and row count over time
- dbt model run duration
- Data quality failure rate from GE

**Phase 7 — Docs + polish:**
- Architecture diagram image
- 5-minute quickstart in README
- Grafana dashboard screenshots
- Design decisions write-up
