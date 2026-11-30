SELECT
    o.order_id,
    o.customer_id,
    CAST(o.order_date AS TIMESTAMP) AS order_timestamp,
    DATE(CAST(o.order_date AS TIMESTAMP)) AS order_date,
    UPPER(TRIM(o.order_status)) AS order_status,
    o.payment_method,
    NULLIF(o.shipping_carrier, 'None') AS shipping_carrier,
    CAST(o.shipping_amount AS NUMERIC) AS shipping_amount,
    CAST(o.tax_amount AS NUMERIC) AS tax_amount,
    CAST(o.total_amount AS NUMERIC) AS total_amount
FROM {{ source('raw_stage', 'raw_orders') }} o
