{{ config(materialized='view') }}

SELECT
    TRIM(order_id) AS order_id,
    TRIM(customer_id) AS customer_id,
    TRIM(product_id) AS product_id,
    CAST(quantity AS INTEGER) AS quantity,
    CAST(unit_price AS NUMERIC(12, 2)) AS unit_price,
    UPPER(COALESCE(TRIM(currency), 'USD')) AS currency,
    LOWER(TRIM(status)) AS order_status,
    CAST(order_timestamp AS TIMESTAMP) AS order_ts,
    DATE(CAST(order_timestamp AS TIMESTAMP)) AS order_date
FROM public.bronze_orders
WHERE order_id IS NOT NULL
  AND customer_id IS NOT NULL
  AND quantity > 0
