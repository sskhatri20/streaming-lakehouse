{{
  config(
    materialized = 'incremental',
    unique_key   = ['product_id', 'window_start']
  )
}}

WITH base AS (
    SELECT
        product_id,
        DATE_TRUNC('minute', traded_at)     AS window_start,
        price,
        size,
        traded_at
    FROM {{ ref('stg_trades') }}
    {% if is_incremental() %}
    WHERE traded_at >= (
        SELECT COALESCE(MAX(window_start), '1970-01-01') FROM {{ this }}
    ) - INTERVAL '1 minute'
    {% endif %}
)

SELECT
    product_id,
    window_start,
    window_start + INTERVAL '1 minute'             AS window_end,
    FIRST_VALUE(price) OVER w                      AS open,
    MAX(price)         OVER w                      AS high,
    MIN(price)         OVER w                      AS low,
    LAST_VALUE(price)  OVER w                      AS close,
    SUM(size)          OVER w                      AS volume,
    SUM(price::DOUBLE * size::DOUBLE)  OVER w       AS volume_usd,
    COUNT(*)           OVER w                      AS trade_count
FROM base
WINDOW w AS (
    PARTITION BY product_id, window_start
    ORDER BY traded_at
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
)
QUALIFY ROW_NUMBER() OVER (PARTITION BY product_id, window_start ORDER BY traded_at DESC) = 1
