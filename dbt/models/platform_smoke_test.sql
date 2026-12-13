{{ config(
    materialized='table',
    file_format='iceberg'
) }}

SELECT
    state,
    COUNT(*) AS order_count
FROM iceberg.bronze.sale_order
GROUP BY state