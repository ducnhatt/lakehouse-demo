{{ config(severity='warn') }}

-- Gold SLO (soft warning): >= 95% of `dim_customer` rows in the current batch (excluding unknown row '-1')
-- have a non-null, non-blank `customer_name`.
-- Scoped to rows updated in the current batch via `gold_processing_time` (full table if unset).

with batch as (
    select customer_name
    from {{ ref('dim_customer') }}
    where customer_key <> '-1'
    {% if var('gold_processing_time', none) is not none %}
      and source_processing_time = date_trunc('hour', cast('{{ var("gold_processing_time") }}' as timestamp))
    {% endif %}
),

stats as (
    select
        count(*) as total_rows,
        sum(
            case
                when customer_name is not null and trim(customer_name) <> '' then 1
                else 0
            end
        ) as valid_name_rows
    from batch
)

select
    total_rows,
    valid_name_rows,
    round(100.0 * valid_name_rows / total_rows, 2) as valid_name_pct
from stats
where total_rows > 0
  and (1.0 * valid_name_rows / total_rows) < 0.95
