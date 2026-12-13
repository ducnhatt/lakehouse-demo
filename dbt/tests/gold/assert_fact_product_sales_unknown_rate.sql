{{ config(severity='warn') }}

-- Gold SLO (soft warning): Unknown dimension fallback rate in `fact_product_sales` must be < 5%
-- for `date_key = -1`, `customer_key = '-1'`, and `product_key = '-1'`.
-- Scoped to rows updated in the current batch via `gold_processing_time` (full table if unset).

with batch as (
    select
        date_key,
        customer_key,
        product_key
    from {{ ref('fact_product_sales') }}
    {% if var('gold_processing_time', none) is not none %}
    where source_processing_time = date_trunc('hour', cast('{{ var("gold_processing_time") }}' as timestamp))
    {% endif %}
),

stats as (
    select
        count(*) as total_rows,
        sum(case when date_key = -1 then 1 else 0 end) as unknown_date_rows,
        sum(case when customer_key = '-1' then 1 else 0 end) as unknown_customer_rows,
        sum(case when product_key = '-1' then 1 else 0 end) as unknown_product_rows
    from batch
)

select
    total_rows,
    unknown_date_rows,
    round(100.0 * unknown_date_rows / total_rows, 2) as unknown_date_pct,
    unknown_customer_rows,
    round(100.0 * unknown_customer_rows / total_rows, 2) as unknown_customer_pct,
    unknown_product_rows,
    round(100.0 * unknown_product_rows / total_rows, 2) as unknown_product_pct
from stats
where total_rows > 0
  and (
      (1.0 * unknown_date_rows / total_rows) >= 0.05
      or (1.0 * unknown_customer_rows / total_rows) >= 0.05
      or (1.0 * unknown_product_rows / total_rows) >= 0.05
  )
