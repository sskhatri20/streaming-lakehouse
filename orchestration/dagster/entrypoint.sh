#!/bin/bash
# Generate dbt manifest before starting Dagster (required by @dbt_assets decorator)
set -e

DBT_DIR="${DBT_PROJECT_DIR:-/opt/dagster/dbt}"
PROFILES_DIR="${DBT_PROFILES_DIR:-/opt/dagster/dbt}"
TARGET_DIR="$DBT_DIR/target"
MANIFEST="$TARGET_DIR/manifest.json"

mkdir -p "$TARGET_DIR"

if [ ! -f "$MANIFEST" ]; then
    echo "Generating dbt manifest ..."
    dbt parse \
        --project-dir "$DBT_DIR" \
        --profiles-dir "$PROFILES_DIR" \
        --target-path "$TARGET_DIR" \
        --no-version-check \
        2>&1 || echo "dbt parse warning — will retry on next restart"
else
    echo "dbt manifest found at $MANIFEST"
fi

exec "$@"
