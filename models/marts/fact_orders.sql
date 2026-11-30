WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),
item_summary AS (
    SELECT
        order_id,
        COUNT(order_item_id) AS distinct_items,
        SUM(CAST(quantity AS INT64)) AS total_units
    FROM {{ source('raw_stage', 'raw_order_items') }}
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.customer_id,
    o.order_timestamp,
    o.order_date,
    o.order_status,
    o.payment_method,
    o.shipping_carrier,
    COALESCE(i.distinct_items, 0) AS distinct_items,
    COALESCE(i.total_units, 0) AS total_units,
    o.shipping_amount,
    o.tax_amount,
    o.total_amount
FROM orders o
LEFT JOIN item_summary i
    ON o.order_id = i.order_id
