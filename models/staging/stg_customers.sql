SELECT
    customer_id,
    first_name,
    last_name,
    CONCAT(first_name, ' ', last_name) AS full_name,
    LOWER(TRIM(email)) AS email,
    city,
    state,
    country,
    CAST(created_at AS TIMESTAMP) AS customer_created_at
FROM {{ source('raw_stage', 'raw_customers') }}
WHERE customer_id IS NOT NULL
