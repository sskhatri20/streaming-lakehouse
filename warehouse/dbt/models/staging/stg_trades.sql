{{
  config(
    materialized = 'incremental',
    unique_key   = 'trade_id',
    on_schema_change = 'sync_all_columns'
  )
}}

WITH raw AS (
    SELECT
        trade_id::BIGINT                        AS trade_id,
        product_id,
        LOWER(side)                             AS side,
        price::DECIMAL(18, 8)                   AS price,
        size::DECIMAL(18, 8)                    AS size,
        traded_at::TIMESTAMP                    AS traded_at,
        trade_date::DATE                        AS trade_date,
        sequence::BIGINT                        AS sequence,
        maker_order_id,
        taker_order_id,
        ingest_time::TIMESTAMP                  AS ingest_time
    FROM read_parquet(
        's3://lakehouse/warehouse/raw/trades/data/**/*.parquet',
        hive_partitioning = true
    )
    WHERE trade_id IS NOT NULL
      AND price     IS NOT NULL
      AND size      IS NOT NULL
      AND traded_at IS NOT NULL
      AND price > 0
      AND size  > 0
)

SELECT *
FROM raw

{% if is_incremental() %}
WHERE ingest_time > (SELECT COALESCE(MAX(ingest_time), '1970-01-01') FROM {{ this }})
{% endif %}
