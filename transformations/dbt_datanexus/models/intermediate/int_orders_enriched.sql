{{ config(materialized='view') }}

SELECT
    o.order_id,
    o.customer_id,
    c.customer_name,
    c.region,
    c.segment,
    o.product_id,
    p.product_name,
    p.category,
    o.quantity,
    o.unit_price,
    ROUND(o.quantity * o.unit_price, 2) AS total_amount,
    o.order_status,
    o.order_date
FROM {{ ref('stg_orders') }} o
LEFT JOIN public.bronze_customers c
  ON o.customer_id = c.customer_id
LEFT JOIN public.bronze_products p
  ON o.product_id = p.product_id
WHERE o.order_status <> 'cancelled'
