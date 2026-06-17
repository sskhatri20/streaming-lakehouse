{{
  config(
    materialized = 'incremental',
    unique_key   = 'trade_id'
  )
}}

SELECT
    trade_id,
    product_id,
    side,
    price,
    size,
    price::DOUBLE * size::DOUBLE            AS notional_usd,
    traded_at,
    DATE_TRUNC('hour',  traded_at)          AS traded_hour,
    DATE_TRUNC('minute', traded_at)         AS traded_minute,
    sequence,
    maker_order_id,
    taker_order_id,
    ingest_time
FROM {{ ref('stg_trades') }}

{% if is_incremental() %}
WHERE ingest_time > (SELECT COALESCE(MAX(ingest_time), '1970-01-01') FROM {{ this }})
{% endif %}
