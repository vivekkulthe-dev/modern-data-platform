SELECT
    p.product_id,
    p.product_name,
    p.sku,
    c.category_name,
    c.department,
    CAST(p.price AS NUMERIC) AS unit_price,
    CAST(p.cost AS NUMERIC) AS unit_cost,
    CAST(p.price AS NUMERIC) - CAST(p.cost AS NUMERIC) AS unit_margin,
    CAST(p.stock_quantity AS INT64) AS stock_quantity,
    CAST(p.is_active AS BOOL) AS is_active
FROM {{ source('raw_stage', 'raw_products') }} p
LEFT JOIN {{ source('raw_stage', 'raw_categories') }} c
    ON CAST(p.category_id AS INT64) = CAST(c.category_id AS INT64)
