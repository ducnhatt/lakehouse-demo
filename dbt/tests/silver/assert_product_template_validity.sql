{{ config(severity='error') }}

-- Silver SLO: `product_template.list_price >= 0`

select
    id,
    write_date,
    list_price,
    _processing_time
from {{ ref('product_template') }}
where list_price < 0
{% if var('silver_processing_time', none) is not none %}
  and _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
{% endif %}
