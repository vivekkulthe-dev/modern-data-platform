SELECT
    e.event_id,
    e.event_timestamp,
    e.event_date,
    e.event_type,
    e.customer_id,
    c.country AS customer_country,
    e.session_id,
    e.device_type,
    e.order_id,
    e.event_amount
FROM {{ ref('stg_clickstream_events') }} e
LEFT JOIN {{ ref('dim_customers') }} c
    ON e.customer_id = c.customer_id
