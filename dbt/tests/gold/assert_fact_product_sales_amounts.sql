{{ config(severity='error') }}

-- Gold SLO: `fact_product_sales` monetary integrity checks
--   `line_subtotal >= 0`, `line_tax >= 0`, and `ABS((line_subtotal + line_tax) - line_total) <= 0.01`
-- Scoped to rows updated in the current batch via `gold_processing_time` (full table if unset).

with batch as (
    select
        order_line_id,
        order_id,
        order_number,
        line_subtotal,
        line_tax,
        line_total,
        source_processing_time
    from {{ ref('fact_product_sales') }}
    {% if var('gold_processing_time', none) is not none %}
    where source_processing_time = date_trunc('hour', cast('{{ var("gold_processing_time") }}' as timestamp))
    {% endif %}
)

select
    order_line_id,
    order_id,
    order_number,
    line_subtotal,
    line_tax,
    line_total,
    case
        when line_subtotal is null or line_subtotal < 0 then 'invalid_line_subtotal'
        when line_tax is null or line_tax < 0 then 'invalid_line_tax'
        when line_total is null then 'null_line_total'
        when abs((line_subtotal + line_tax) - line_total) > 0.01 then 'line_amount_sum_mismatch'
    end as failure_reason,
    source_processing_time
from batch
where line_subtotal is null
   or line_subtotal < 0
   or line_tax is null
   or line_tax < 0
   or line_total is null
   or abs((line_subtotal + line_tax) - line_total) > 0.01
