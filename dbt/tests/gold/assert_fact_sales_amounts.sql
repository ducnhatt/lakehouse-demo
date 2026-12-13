{{ config(severity='error') }}

-- Gold SLO: `fact_sales` monetary integrity checks
--   `subtotal_amount >= 0`, `tax_amount >= 0`, and `ABS((subtotal_amount + tax_amount) - total_amount) <= 0.01`
-- Scoped to rows updated in the current batch via `gold_processing_time` (full table if unset).

with batch as (
    select
        order_id,
        order_number,
        subtotal_amount,
        tax_amount,
        total_amount,
        source_processing_time
    from {{ ref('fact_sales') }}
    {% if var('gold_processing_time', none) is not none %}
    where source_processing_time = date_trunc('hour', cast('{{ var("gold_processing_time") }}' as timestamp))
    {% endif %}
)

select
    order_id,
    order_number,
    subtotal_amount,
    tax_amount,
    total_amount,
    case
        when subtotal_amount is null or subtotal_amount < 0 then 'invalid_subtotal_amount'
        when tax_amount is null or tax_amount < 0 then 'invalid_tax_amount'
        when total_amount is null then 'null_total_amount'
        when abs((subtotal_amount + tax_amount) - total_amount) > 0.01 then 'amount_sum_mismatch'
    end as failure_reason,
    source_processing_time
from batch
where subtotal_amount is null
   or subtotal_amount < 0
   or tax_amount is null
   or tax_amount < 0
   or total_amount is null
   or abs((subtotal_amount + tax_amount) - total_amount) > 0.01
