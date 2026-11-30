SELECT
    event_id,
    CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,
    DATE(event_date) AS event_date,
    UPPER(TRIM(event_type)) AS event_type,
    customer_id,
    session_id,
    device_type,
    NULLIF(CAST(order_id AS STRING), '') AS order_id,
    CAST(total_amount AS NUMERIC) AS event_amount
FROM {{ source('raw_stage', 'staging_orders_events') }}
