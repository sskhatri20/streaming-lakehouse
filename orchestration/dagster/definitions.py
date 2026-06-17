"""
Dagster definitions for the streaming-lakehouse pipeline.

Asset graph:
  raw_trades (external Iceberg source)
    └─► stg_trades  (dbt staging model)
          └─► [gx_validate_stg_trades]  ← asset check (Phase 5)
                └─► fct_trades, ohlcv_1m, vwap_5m  (dbt mart models)

Schedule: every 5 minutes.
Backfill: available via Dagster UI Partitions page.
"""
from __future__ import annotations

import os
from pathlib import Path

from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    Definitions,
    ScheduleDefinition,
    asset_check,
    define_asset_job,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

# ── dbt project location ─────────────────────────────────────────────────────
DBT_PROJECT_DIR = Path(os.getenv("DBT_PROJECT_DIR", "/opt/dagster/dbt"))
DBT_PROFILES_DIR = Path(os.getenv("DBT_PROFILES_DIR", "/opt/dagster/dbt"))

dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    packaged_project_dir=DBT_PROJECT_DIR,
)


@dbt_assets(manifest=dbt_project.manifest_path)
def lakehouse_dbt_assets(context, dbt: DbtCliResource):
    """Run all dbt models: stg_trades → fct_trades, ohlcv_1m, vwap_5m."""
    yield from dbt.cli(["build", "--exclude", "tag:skip"], context=context).stream()


# ── Great Expectations asset check on stg_trades ──────────────────────────────
@asset_check(
    asset="stg_trades",
    name="gx_stg_trades_quality",
    description="GE suite: price>0, size>0, side in {buy,sell}, product in allowed set.",
)
def gx_stg_trades_check(context) -> AssetCheckResult:
    from gx_validate import run_validation

    duckdb_path = os.getenv("DUCKDB_PATH", "/tmp/dbt/lakehouse.duckdb")
    passed, metadata = run_validation(duckdb_path)
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,
        metadata=metadata,
    )


# ── Resources ─────────────────────────────────────────────────────────────────
dbt_resource = DbtCliResource(
    project_dir=dbt_project,
    profiles_dir=str(DBT_PROFILES_DIR),
)

# ── Schedule: run dbt every 5 minutes ────────────────────────────────────────
pipeline_job = define_asset_job(
    "lakehouse_pipeline",
    selection=[lakehouse_dbt_assets],
)

pipeline_schedule = ScheduleDefinition(
    name="every_5_minutes",
    job=pipeline_job,
    cron_schedule="*/5 * * * *",
)

# ── Definitions ───────────────────────────────────────────────────────────────
defs = Definitions(
    assets=[lakehouse_dbt_assets],
    asset_checks=[gx_stg_trades_check],
    resources={"dbt": dbt_resource},
    schedules=[pipeline_schedule],
)
