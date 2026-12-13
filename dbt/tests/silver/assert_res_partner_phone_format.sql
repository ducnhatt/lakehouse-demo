{{ config(severity='warn') }}

-- Silver SLO (soft warning): non-null `res_partner.phone` values in the current batch
-- match the allowed format (digits, spaces, '+', '-', '()', '.').

select
    id,
    write_date,
    phone,
    _processing_time
from {{ ref('res_partner') }}
where phone is not null
  and trim(phone) <> ''
  and not rlike(trim(phone), '^[0-9 +().-]+$')
{% if var('silver_processing_time', none) is not none %}
  and _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
{% endif %}
