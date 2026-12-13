{{ config(severity='error') }}

-- Silver SLO: `sale_order_line` domain and range validity checks
--   1. `state` in ('draft', 'sent', 'sale', 'cancel') for all lines
--   2. `product_uom_qty >= 0`, `price_unit >= 0`, `discount` between 0 and 100 where `is_product_line = true`

with batch as (
    select
        id,
        order_id,
        write_date,
        state,
        is_product_line,
        product_uom_qty,
        price_unit,
        discount,
        _processing_time
    from {{ ref('sale_order_line') }}
    {% if var('silver_processing_time', none) is not none %}
    where _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
    {% endif %}
)
select
    id,
    order_id,
    write_date,
    state,
    is_product_line,
    product_uom_qty,
    price_unit,
    discount,
    case
        when state is null or state not in ('draft', 'sent', 'sale', 'cancel') then 'invalid_state'
        when is_product_line = true and product_uom_qty < 0 then 'negative_quantity'
        when is_product_line = true and price_unit < 0 then 'negative_price_unit'
        when is_product_line = true and (coalesce(discount, 0) < 0 or coalesce(discount, 0) > 100) then 'discount_out_of_range'
    end as failure_reason,
    _processing_time
from batch
where state is null
   or state not in ('draft', 'sent', 'sale', 'cancel')
   or (
       is_product_line = true
       and (
           product_uom_qty < 0
           or price_unit < 0
           or coalesce(discount, 0) < 0
           or coalesce(discount, 0) > 100
       )
   )
