SELECT
    product_id,
    product_name,
    sku,
    category_name,
    department,
    unit_price,
    unit_cost,
    unit_margin,
    stock_quantity,
    is_active
FROM {{ ref('stg_products') }}
