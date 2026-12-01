{{ config(materialized='table') }}

SELECT
    customer_id,
    customer_name,
    COALESCE(region, 'unknown') AS region,
    COALESCE(segment, 'unknown') AS segment,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS avg_order_value,
    MIN(order_date) AS first_order_date,
    MAX(order_date) AS last_order_date
FROM {{ ref('int_orders_enriched') }}
GROUP BY 1, 2, 3, 4
