{{ config(severity='warn') }}

-- Silver SLO (soft warning): >= 90% of `res_partner` rows in the current batch
-- have a non-null email containing '@'.

with batch as (
    select email
    from {{ ref('res_partner') }}
    {% if var('silver_processing_time', none) is not none %}
    where _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
    {% endif %}
),
stats as (
    select
        count(*) as total_rows,
        sum(
            case
                when email is not null and instr(email, '@') > 1 then 1
                else 0
            end
        ) as valid_email_rows
    from batch
)
select
    total_rows,
    valid_email_rows,
    round(100.0 * valid_email_rows / total_rows, 2) as valid_email_pct
from stats
where total_rows > 0
  and (1.0 * valid_email_rows / total_rows) < 0.90
