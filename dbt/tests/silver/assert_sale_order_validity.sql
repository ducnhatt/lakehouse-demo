{{ config(severity='error') }}

-- Silver SLO: `sale_order.state` must be one of ('draft', 'sent', 'sale', 'cancel')

select
    id,
    write_date,
    state,
    _processing_time
from {{ ref('sale_order') }}
where (
    state is null
    or state not in ('draft', 'sent', 'sale', 'cancel')
)
{% if var('silver_processing_time', none) is not none %}
  and _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
{% endif %}
