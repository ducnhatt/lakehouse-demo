{{ config(materialized='incremental', incremental_strategy='merge', unique_key=['id', 'write_date'], file_format='iceberg', partition_by=['hours(write_date)']) }}

with source_data as (
    select * from {{ source('bronze', 'product_template') }}
    {% if var('silver_processing_time', none) is not none %}
    where _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
    {% endif %}
), normalized as (
    select
        s.id as id,
        s.sequence as sequence,
        s.categ_id as categ_id,
        s.uom_id as uom_id,
        s.company_id as company_id,
        s.color as color,
        s.create_uid as create_uid,
        s.write_uid as write_uid,
        s.type as type,
        s.service_tracking as service_tracking,
        nullif(regexp_replace(trim(s.default_code), '_+$', ''), '') as default_code,
        s.name as name,
        s.description as description,
        s.description_purchase as description_purchase,
        s.description_sale as description_sale,
        s.product_properties as product_properties,
        cast(s.list_price as decimal(16,2)) as list_price,
        s.volume as volume,
        cast(s.weight as decimal(16,4)) as weight,
        s.sale_ok as sale_ok,
        s.purchase_ok as purchase_ok,
        s.active as active,
        s.can_image_1024_be_zoomed as can_image_1024_be_zoomed,
        s.has_configurable_attributes as has_configurable_attributes,
        s.is_favorite as is_favorite,
        s.create_date as create_date,
        s.write_date as write_date,
        s.property_account_income_id as property_account_income_id,
        s.property_account_expense_id as property_account_expense_id,
        s.service_type as service_type,
        s.expense_policy as expense_policy,
        s.invoice_policy as invoice_policy,
        s.sale_line_warn_msg as sale_line_warn_msg,
        s._processing_time as _processing_time,
        s._ingestion_ts as _ingestion_ts,
        s._ingestion_run_id as _ingestion_run_id,
        nullif(regexp_replace(trim(get_json_object(s.name, '$.en_US')), '_+$', ''), '') as product_name_clean,
        nullif(regexp_replace(trim(get_json_object(s.description_sale, '$.en_US')), '_+$', ''), '') as description_sale_clean
    from source_data s
), ranked as (
    select normalized.*, row_number() over (partition by id, write_date order by _processing_time desc, _ingestion_ts desc) as _source_rn
    from normalized
)
select id,
       sequence,
       categ_id,
       uom_id,
       company_id,
       color,
       create_uid,
       write_uid,
       type,
       service_tracking,
       default_code,
       name,
       description,
       description_purchase,
       description_sale,
       product_properties,
       list_price,
       volume,
       weight,
       sale_ok,
       purchase_ok,
       active,
       can_image_1024_be_zoomed,
       has_configurable_attributes,
       is_favorite,
       create_date,
       write_date,
       property_account_income_id,
       property_account_expense_id,
       service_type,
       expense_policy,
       invoice_policy,
       sale_line_warn_msg,
       _processing_time,
       _ingestion_ts,
       _ingestion_run_id,
       product_name_clean,
       description_sale_clean
       ,cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S") }}' as timestamp) as _silver_processed_at,
       'product_template' as _silver_model_name,
       sha2(concat_ws('||', cast(id as string), cast(write_date as string)), 256) as _record_hash
from ranked
where _source_rn = 1

