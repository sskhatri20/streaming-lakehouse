"""
Great Expectations validation for stg_trades.

Reads the stg_trades table from DuckDB, runs an in-memory GE suite,
quarantines any failing rows into a `trades_rejected` table in the same
DuckDB file, and returns (passed: bool, metadata: dict).
"""
from __future__ import annotations

import logging
from typing import Any

log = logging.getLogger(__name__)

ALLOWED_PRODUCTS = {"BTC-USD", "ETH-USD", "SOL-USD"}
ALLOWED_SIDES = {"buy", "sell"}


def run_validation(duckdb_path: str) -> tuple[bool, dict[str, Any]]:
    import duckdb
    import great_expectations as gx
    import pandas as pd

    con = duckdb.connect(duckdb_path, read_only=False)

    # Check that stg_trades exists
    tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    if "stg_trades" not in tables:
        log.warning("stg_trades not found — skipping GE validation")
        return True, {"warning": "stg_trades table not yet populated"}

    df: pd.DataFrame = con.execute("SELECT * FROM stg_trades").df()

    if df.empty:
        return True, {"rows_validated": 0, "failures": 0}

    # ── GE ephemeral context ─────────────────────────────────────────────────
    context = gx.get_context(mode="ephemeral")
    ds = context.sources.add_pandas("stg_trades_source")
    da = ds.add_dataframe_asset("stg_trades")
    batch_request = da.build_batch_request(dataframe=df)

    suite = context.add_expectation_suite("stg_trades_suite")
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite=suite,
    )

    validator.expect_column_values_to_not_be_null("price")
    validator.expect_column_values_to_not_be_null("size")
    validator.expect_column_values_to_not_be_null("traded_at")
    validator.expect_column_values_to_not_be_null("trade_id")

    validator.expect_column_values_to_be_between("price", min_value=0, strict_min=True)
    validator.expect_column_values_to_be_between("size",  min_value=0, strict_min=True)

    validator.expect_column_values_to_be_in_set("side",       value_set=list(ALLOWED_SIDES))
    validator.expect_column_values_to_be_in_set("product_id", value_set=list(ALLOWED_PRODUCTS))

    # timestamp must not be in the future (allow 1-hour clock skew)
    validator.expect_column_values_to_be_between(
        "traded_at",
        max_value=pd.Timestamp.utcnow().replace(tzinfo=None) + pd.Timedelta(hours=1),
    )

    results = validator.validate()
    suite_passed = bool(results["success"])

    # ── Quarantine bad rows ──────────────────────────────────────────────────
    failed_expectations = [
        r for r in results["results"] if not r["success"]
    ]

    if not suite_passed:
        # Build a mask of rows that violate at least one expectation
        bad_mask = (
            df["price"].isna() | (df["price"] <= 0) |
            df["size"].isna()  | (df["size"]  <= 0) |
            df["traded_at"].isna() |
            df["trade_id"].isna() |
            ~df["side"].isin(ALLOWED_SIDES) |
            ~df["product_id"].isin(ALLOWED_PRODUCTS)
        )
        rejected = df[bad_mask].copy()
        rejected["rejection_reason"] = "failed_gx_suite"

        if not rejected.empty:
            con.execute("""
                CREATE TABLE IF NOT EXISTS trades_rejected AS
                SELECT *, '' AS rejection_reason FROM stg_trades LIMIT 0
            """)
            con.register("_rejected_df", rejected)
            con.execute("INSERT INTO trades_rejected SELECT * FROM _rejected_df")
            log.warning("quarantined %d rows to trades_rejected", len(rejected))

    con.close()

    metadata = {
        "rows_validated":        len(df),
        "suite_passed":          suite_passed,
        "failed_expectation_count": len(failed_expectations),
        "failed_expectations":   [e["expectation_config"]["expectation_type"]
                                  for e in failed_expectations],
    }
    return suite_passed, metadata
