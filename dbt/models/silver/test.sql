{{ config(materialized='incremental', incremental_strategy='merge', unique_key=['id', 'write_date'], file_format='iceberg', partition_by=['hours(write_date)'], tags=['test']) }}

with source_data as (
    select * from {{ source('bronze', 'test') }}
    {% if is_incremental() %}
    where _processing_time >= (select coalesce(max(_processing_time), timestamp '1900-01-01') from {{ this }})
    {% endif %}
), normalized as (
    select
        cast(s.id as int) as id,
        nullif(regexp_replace(trim(s.name), '_+$', ''), '') as name,
        cast(s.amount as decimal(16,2)) as amount,
        s.state as state,
        s.create_date as create_date,
        s.write_date as write_date,
        s._processing_time as _processing_time,
        s._ingestion_ts as _ingestion_ts,
        s._ingestion_run_id as _ingestion_run_id
    from source_data s
), ranked as (
    select
        normalized.*,
        row_number() over (
            partition by id, write_date
            order by _processing_time desc, _ingestion_ts desc
        ) as _source_rn
    from normalized
)
select
    id,
    name,
    amount,
    state,
    create_date,
    write_date,
    _processing_time,
    _ingestion_ts,
    _ingestion_run_id
from ranked
where _source_rn = 1
