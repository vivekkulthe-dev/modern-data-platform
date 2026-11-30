WITH customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),
order_metrics AS (
    SELECT
        customer_id,
        COUNT(order_id) AS total_orders,
        SUM(total_amount) AS lifetime_value,
        MIN(order_timestamp) AS first_order_at,
        MAX(order_timestamp) AS last_order_at
    FROM {{ ref('stg_orders') }}
    WHERE order_status != 'CANCELLED'
    GROUP BY customer_id
)
SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.city,
    c.state,
    c.country,
    c.customer_created_at,
    COALESCE(m.total_orders, 0) AS total_orders,
    COALESCE(m.lifetime_value, 0) AS lifetime_value,
    m.first_order_at,
    m.last_order_at
FROM customers c
LEFT JOIN order_metrics m
    ON c.customer_id = m.customer_id
