{{
  config(
    materialized = 'incremental',
    unique_key   = ['product_id', 'window_start']
  )
}}

WITH base AS (
    SELECT
        product_id,
        -- 5-minute buckets
        DATE_TRUNC('minute', traded_at) - (
            EXTRACT(minute FROM traded_at)::INT % 5
        ) * INTERVAL '1 minute'                    AS window_start,
        price,
        size
    FROM {{ ref('stg_trades') }}
    {% if is_incremental() %}
    WHERE traded_at >= (
        SELECT COALESCE(MAX(window_start), '1970-01-01') FROM {{ this }}
    ) - INTERVAL '5 minutes'
    {% endif %}
)

SELECT
    product_id,
    window_start,
    window_start + INTERVAL '5 minutes'            AS window_end,
    SUM(price::DOUBLE * size::DOUBLE) / NULLIF(SUM(size::DOUBLE), 0)  AS vwap,
    SUM(size::DOUBLE)                                                 AS volume,
    SUM(price::DOUBLE * size::DOUBLE)                                 AS volume_usd,
    COUNT(*)                                       AS trade_count,
    MIN(price)                                     AS low,
    MAX(price)                                     AS high
FROM base
GROUP BY product_id, window_start
