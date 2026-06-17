"""
Prometheus metrics exporter for the streaming-lakehouse pipeline.

Reads DuckDB (shared via dbt_duckdb volume) every 30 seconds and exposes:
  lakehouse_stg_trades_total        - row count per product_id
  lakehouse_fct_trades_total        - total fct_trades rows
  lakehouse_dq_rejected_total       - rows quarantined by Great Expectations
  lakehouse_e2e_lag_seconds{q}      - avg / p95 end-to-end lag (traded_at → ingest_time)
  lakehouse_last_trade_age_seconds  - seconds since the most recent trade in stg_trades
"""
from __future__ import annotations

import logging
import os
import time

import duckdb
from prometheus_client import Gauge, start_http_server

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

DUCKDB_PATH = os.getenv("DUCKDB_PATH", "/tmp/dbt/lakehouse.duckdb")
SCRAPE_INTERVAL = int(os.getenv("SCRAPE_INTERVAL", "30"))
PORT = int(os.getenv("METRICS_PORT", "8001"))

# ── Gauge definitions ─────────────────────────────────────────────────────────
KNOWN_PRODUCTS = ["BTC-USD", "ETH-USD", "SOL-USD"]

stg_rows = Gauge("lakehouse_stg_trades_total", "Row count in stg_trades", ["product_id"])
fct_rows = Gauge("lakehouse_fct_trades_total", "Row count in fct_trades")
rejected_rows = Gauge("lakehouse_dq_rejected_total", "Rows quarantined by Great Expectations")
e2e_lag = Gauge("lakehouse_e2e_lag_seconds", "End-to-end lag in seconds (traded_at→ingest_time)", ["quantile"])
last_trade_age = Gauge("lakehouse_last_trade_age_seconds", "Seconds since the most recent stg_trades row")
ohlcv_rows = Gauge("lakehouse_ohlcv_1m_total", "Row count in ohlcv_1m")
vwap_rows = Gauge("lakehouse_vwap_5m_total", "Row count in vwap_5m")

# Pre-initialize labeled gauges so they appear in Prometheus even before data arrives.
# Without this, labeled gauges only show up after the first .set() call.
for _p in KNOWN_PRODUCTS:
    stg_rows.labels(product_id=_p).set(0)
e2e_lag.labels(quantile="avg").set(0)
e2e_lag.labels(quantile="0.95").set(0)


def collect() -> None:
    try:
        con = duckdb.connect(DUCKDB_PATH, read_only=True)
    except Exception as exc:
        log.warning("Cannot open DuckDB (%s) — skipping collection cycle", exc)
        return

    try:
        tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}

        if "stg_trades" in tables:
            for product_id, count in con.execute(
                "SELECT product_id, COUNT(*) FROM stg_trades GROUP BY product_id"
            ).fetchall():
                stg_rows.labels(product_id=product_id).set(count)

            row = con.execute(
                """
                SELECT
                    AVG(EXTRACT(EPOCH FROM (ingest_time - traded_at))),
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (ingest_time - traded_at))),
                    EXTRACT(EPOCH FROM (NOW() - MAX(ingest_time)))
                FROM stg_trades
                WHERE ingest_time IS NOT NULL AND traded_at IS NOT NULL
                """
            ).fetchone()
            if row and row[0] is not None:
                e2e_lag.labels(quantile="avg").set(row[0])
                e2e_lag.labels(quantile="0.95").set(row[1])
                last_trade_age.set(max(0, row[2] or 0))

        if "fct_trades" in tables:
            fct_rows.set(con.execute("SELECT COUNT(*) FROM fct_trades").fetchone()[0])

        if "ohlcv_1m" in tables:
            ohlcv_rows.set(con.execute("SELECT COUNT(*) FROM ohlcv_1m").fetchone()[0])

        if "vwap_5m" in tables:
            vwap_rows.set(con.execute("SELECT COUNT(*) FROM vwap_5m").fetchone()[0])

        if "trades_rejected" in tables:
            rejected_rows.set(con.execute("SELECT COUNT(*) FROM trades_rejected").fetchone()[0])

        log.info("collection cycle complete — tables present: %s", sorted(tables))

    except Exception as exc:
        log.warning("Collection error: %s", exc)
    finally:
        con.close()


def main() -> None:
    start_http_server(PORT)
    log.info("metrics-exporter listening on :%d  (scrape interval: %ds)", PORT, SCRAPE_INTERVAL)
    while True:
        collect()
        time.sleep(SCRAPE_INTERVAL)


if __name__ == "__main__":
    main()
