{{ config(severity='error') }}

-- Gold SLO: `dim_date` must contain the unknown sentinel row (`date_key = -1`).

select 'missing_unknown_date_row' as failure_reason
from {{ ref('dim_date') }}
having count(case when date_key = -1 then 1 end) = 0
