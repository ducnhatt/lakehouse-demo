{{ config(severity='warn') }}

-- Gold SLO (soft warning): >= 95% of `fact_product_sales` lines have `discount_percent <= 50`.
-- Scoped to rows updated in the current batch via `gold_processing_time` (full table if unset).

with batch as (
    select discount_percent
    from {{ ref('fact_product_sales') }}
    {% if var('gold_processing_time', none) is not none %}
    where source_processing_time = date_trunc('hour', cast('{{ var("gold_processing_time") }}' as timestamp))
    {% endif %}
),

stats as (
    select
        count(*) as total_rows,
        sum(case when coalesce(discount_percent, 0) <= 50 then 1 else 0 end) as within_range_rows
    from batch
)

select
    total_rows,
    within_range_rows,
    round(100.0 * within_range_rows / total_rows, 2) as within_range_pct
from stats
where total_rows > 0
  and (1.0 * within_range_rows / total_rows) < 0.95
