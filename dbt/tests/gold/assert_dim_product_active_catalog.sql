{{ config(severity='warn') }}

-- Gold SLO (soft warning): Active sellable products in `dim_product` (excluding unknown row '-1')
-- should have a non-null, non-blank `product_name` and `list_price > 0`.
-- Scoped to rows ingested in the current batch via `gold_processing_time` (full table if unset).

select
    product_key,
    product_id,
    product_name,
    list_price,
    case
        when product_name is null or trim(product_name) = '' then 'missing_product_name'
        when list_price is null or list_price <= 0 then 'non_positive_list_price'
    end as failure_reason,
    source_processing_time
from {{ ref('dim_product') }}
where product_key <> '-1'
  and is_active = true
  and is_sellable = true
  and (
      product_name is null
      or trim(product_name) = ''
      or list_price is null
      or list_price <= 0
  )
{% if var('gold_processing_time', none) is not none %}
  and source_processing_time = date_trunc('hour', cast('{{ var("gold_processing_time") }}' as timestamp))
{% endif %}
