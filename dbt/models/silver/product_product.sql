{{ config(materialized='incremental', incremental_strategy='merge', unique_key=['id', 'write_date'], file_format='iceberg', partition_by=['hours(write_date)']) }}

with source_data as (
    select * from {{ source('bronze', 'product_product') }}
    {% if var('silver_processing_time', none) is not none %}
    where _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
    {% endif %}
), normalized as (
    select
        cast(s.id as int) as id,
        cast(s.product_tmpl_id as int) as product_tmpl_id,
        s.create_uid as create_uid,
        s.write_uid as write_uid,
        nullif(regexp_replace(trim(s.default_code), '_+$', ''), '') as default_code,
        nullif(regexp_replace(trim(s.barcode), '_+$', ''), '') as barcode,
        nullif(regexp_replace(trim(s.combination_indices), '_+$', ''), '') as combination_indices,
        s.standard_price as standard_price,
        cast(s.volume as decimal(16,4)) as volume,
        cast(s.weight as decimal(16,4)) as weight,
        s.active as active,
        s.can_image_variant_1024_be_zoomed as can_image_variant_1024_be_zoomed,
        s.is_favorite as is_favorite,
        s.is_in_selected_section_of_order as is_in_selected_section_of_order,
        s.write_date as write_date,
        s.create_date as create_date,
        s._processing_time as _processing_time,
        s._ingestion_ts as _ingestion_ts,
        s._ingestion_run_id as _ingestion_run_id,
        cast(from_json(s.standard_price, 'map<string,double>')['1'] as decimal(16,2)) as standard_price_num
    from source_data s
), ranked as (
    select normalized.*, row_number() over (partition by id, write_date order by _processing_time desc, _ingestion_ts desc) as _source_rn
    from normalized
)
select id,
       product_tmpl_id,
       create_uid,
       write_uid,
       default_code,
       barcode,
       combination_indices,
       standard_price,
       volume,
       weight,
       active,
       can_image_variant_1024_be_zoomed,
       is_favorite,
       is_in_selected_section_of_order,
       write_date,
       create_date,
       _processing_time,
       _ingestion_ts,
       _ingestion_run_id,
       standard_price_num,
       cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S") }}' as timestamp) as _silver_processed_at,
       'product_product' as _silver_model_name,
       sha2(concat_ws('||', cast(id as string), cast(write_date as string)), 256) as _record_hash
from ranked
where _source_rn = 1

