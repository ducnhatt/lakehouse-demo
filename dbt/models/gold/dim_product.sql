{#
DIM_PRODUCT: SCD2 theo CẢ variant (product_product) lẫn template (product_template).
Khóa product_key = md5(product_id | write_date variant | write_date template): mỗi cặp version là duy nhất, bất biến
nên key không đổi dù valid_from được tính lại.
Version của variant và template xếp theo THỨ TỰ NẠP (_ingestion_ts), quy tắc valid_from giống dim_customer.
Luồng: KÉO (product/template bị ảnh hưởng + lịch sử Silver) -> 2 TIMELINE riêng (variant, template)
-> GHÉP bằng giao khoảng thời gian -> SO SÁNH với Gold -> MERGE.
Full refresh: kéo mọi product, không so sánh.
#}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='product_key',
    schema='gold',
    file_format='iceberg',
    on_schema_change='ignore'
) }}

{# Lọc batch: incremental có var gold_processing_time thì chỉ đọc partition Silver của giờ đó; còn lại đọc toàn bộ Silver. #}
{% set batch_where %}
    {%- if is_incremental() and var('gold_processing_time', none) is not none -%}
    where _processing_time = date_trunc('hour', cast('{{ var("gold_processing_time") }}' as timestamp))
    {%- endif -%}
{% endset %}


{% set run_ts = "cast('" ~ run_started_at.strftime("%Y-%m-%d %H:%M:%S") ~ "' as timestamp)" %}

with

-- 1. KÉO: danh sách id cần dựng lại (full refresh: mọi variant / template)
batch_variant_ids as (
    select distinct cast(id as int) as product_id
    from {{ ref('product_product') }}
    {{ batch_where }}
),

batch_template_ids as (
    select distinct cast(id as int) as product_template_id
    from {{ ref('product_template') }}
    {{ batch_where }}
),

-- variant cần dựng lại = variant trong batch ∪ variant của template trong batch (tìm trong toàn bộ Silver)
variants_to_rebuild as (
    select product_id from batch_variant_ids
    union
    select cast(id as int)
    from {{ ref('product_product') }}
    where cast(product_tmpl_id as int) in (select product_template_id from batch_template_ids)
),

-- 2. TIMELINE VARIANT: toàn bộ lịch sử Silver của variants_to_rebuild (Silver đã duy nhất theo (id, write_date))
variant_history as (
    select
        cast(id as int) as product_id,
        cast(product_tmpl_id as int) as product_template_id,
        cast(default_code as string) as sku,
        cast(barcode as string) as barcode,
        cast(weight as decimal(16,4)) as weight,
        cast(volume as decimal(16,4)) as volume,
        cast(active as boolean) as is_active,
        create_date,
        write_date,
        _ingestion_run_id as source_ingestion_run_id,
        _processing_time as source_processing_time,
        _ingestion_ts as source_ingestion_ts,
        _silver_processed_at as silver_processed_at,
        _silver_model_name as silver_model_name
    from {{ ref('product_product') }}
    where id is not null
      and write_date is not null
      and cast(id as int) in (select product_id from variants_to_rebuild)
),

-- template cần dựng lại = template trong batch ∪ template của các variant trên (mọi version, kể cả template cũ)
templates_to_rebuild as (
    select product_template_id from batch_template_ids
    union
    select product_template_id from variant_history
),

-- valid_from của variant (giữ mọi version, SCD2), cùng quy tắc với dim_customer:
--   xếp theo THỨ TỰ NẠP (_ingestion_ts), so write_date với write_date lớn nhất của các bản nạp trước
--   - bản nạp đầu: create_date (nếu có, không vượt quá write_date)
--   - write_date lớn hơn: write_date
--   - write_date nhỏ hơn bản đã nạp: ngay sau bản trước (+ load_rn micro giây)
variant_load_ordered as (
    select
        *,
        max(write_date) over (
            partition by product_id
            order by source_ingestion_ts, write_date
            rows between unbounded preceding and 1 preceding
        ) as prev_max_write_date,
        row_number() over (
            partition by product_id
            order by source_ingestion_ts, write_date
        ) as load_rn
    from variant_history
),

variant_starts as (
    select
        *,
        case
            when prev_max_write_date is null then least(create_date, write_date)
            else greatest(write_date, timestampadd(MICROSECOND, load_rn, prev_max_write_date))
        end as valid_from
    from variant_load_ordered
),

variant_timeline as (
    select
        *,
        coalesce(lead(valid_from) over w, timestamp '9999-12-31 23:59:59') as valid_to
    from variant_starts
    window w as (partition by product_id order by valid_from)
),

-- 3. TIMELINE TEMPLATE: toàn bộ lịch sử Silver của templates_to_rebuild (Silver đã duy nhất theo (id, write_date))
template_history as (
    select
        cast(id as int) as product_template_id,
        cast(product_name_clean as string) as product_name,
        cast(type as string) as product_type,
        cast(list_price as decimal(16,2)) as list_price,
        cast(sale_ok as boolean) as is_sellable,
        cast(purchase_ok as boolean) as is_purchasable,
        write_date as template_write_date,
        _processing_time as template_processing_time,
        _ingestion_ts as template_ingestion_ts
    from {{ ref('product_template') }}
    where id is not null
      and write_date is not null
      and cast(id as int) in (select product_template_id from templates_to_rebuild)
),

-- valid_from của template: cùng quy tắc (xếp theo thứ tự nạp), riêng bản nạp đầu lùi về 1900
--   để luôn phủ được variant tạo trước bản template đầu tiên ghi nhận được
template_load_ordered as (
    select
        *,
        max(template_write_date) over (
            partition by product_template_id
            order by template_ingestion_ts, template_write_date
            rows between unbounded preceding and 1 preceding
        ) as prev_max_template_write_date,
        row_number() over (
            partition by product_template_id
            order by template_ingestion_ts, template_write_date
        ) as load_rn
    from template_history
),

template_starts as (
    select
        *,
        case
            when prev_max_template_write_date is null then timestamp '1900-01-01 00:00:00'
            else greatest(template_write_date, timestampadd(MICROSECOND, load_rn, prev_max_template_write_date))
        end as valid_from
    from template_load_ordered
),

template_timeline as (
    select
        *,
        coalesce(lead(valid_from) over w, timestamp '9999-12-31 23:59:59') as valid_to
    from template_starts
    window w as (partition by product_template_id order by valid_from)
),

-- 4. GHÉP: mỗi cặp version variant x version template có khoảng chồng nhau sinh 1 version product
--    (LEFT JOIN để không làm mất variant nếu product_template chưa kịp nạp vào Silver)
timeline as (
    select
        md5(concat_ws('|', cast(v.product_id as string),
            date_format(v.write_date, 'yyyy-MM-dd HH:mm:ss.SSSSSS'),
            coalesce(date_format(t.template_write_date, 'yyyy-MM-dd HH:mm:ss.SSSSSS'), ''))) as product_key,
        v.product_id,
        v.product_template_id,
        t.product_name,
        v.sku,
        v.barcode,
        t.product_type,
        t.list_price,
        v.weight,
        v.volume,
        v.is_active,
        t.is_sellable,
        t.is_purchasable,
        t.template_write_date,
        greatest(v.valid_from, coalesce(t.valid_from, v.valid_from)) as valid_from,
        least(v.valid_to, coalesce(t.valid_to, v.valid_to)) as valid_to,
        least(v.valid_to, coalesce(t.valid_to, v.valid_to)) = timestamp '9999-12-31 23:59:59' as is_current,
        v.write_date,
        greatest(v.source_processing_time, t.template_processing_time) as source_processing_time,
        v.source_ingestion_ts,
        v.source_ingestion_run_id,
        v.silver_processed_at,
        v.silver_model_name
    from variant_timeline v
    left join template_timeline t
        on t.product_template_id = v.product_template_id
       and t.valid_from < v.valid_to
       and v.valid_from < t.valid_to

    union all

    -- dòng unknown cho dòng hàng không tìm được sản phẩm
    select
        '-1', -1, -1, 'UNKNOWN_PRODUCT', null, null, null, null, null, null, null, null, null,
        null,
        timestamp '1900-01-01 00:00:00', timestamp '9999-12-31 23:59:59', true,
        null,
        null, null, null, null, 'dim_product'
)

{% if is_incremental() %}

-- 5. SO SÁNH: chỉ giữ version chưa có trong Gold hoặc khác Gold
-- 6. CẬP NHẬT: dbt MERGE các dòng này theo product_key
select
    t.*,
    coalesce(g._lakehouse_created_at, {{ run_ts }}) as _lakehouse_created_at,
    {{ run_ts }} as _lakehouse_updated_at
from timeline t
left join {{ this }} g
    on g.product_key = t.product_key
where g.product_key is null                 -- version mới
   or not (                                 -- version đã có nhưng đổi
        g.valid_to <=> t.valid_to
    and g.write_date <=> t.write_date
    and g.template_write_date <=> t.template_write_date
    and g.product_template_id <=> t.product_template_id
    and g.product_name <=> t.product_name
    and g.sku <=> t.sku
    and g.barcode <=> t.barcode
    and g.product_type <=> t.product_type
    and g.list_price <=> t.list_price
    and g.weight <=> t.weight
    and g.volume <=> t.volume
    and g.is_active <=> t.is_active
    and g.is_sellable <=> t.is_sellable
    and g.is_purchasable <=> t.is_purchasable
   )

{% else %}

select
    t.*,
    {{ run_ts }} as _lakehouse_created_at,
    {{ run_ts }} as _lakehouse_updated_at
from timeline t

{% endif %}
