{#
DIM_DATE: bảng lịch dùng chung cho 2 fact. 1 dòng/ngày (date_key = yyyyMMdd) + dòng unknown (date_key = -1).
Full refresh: dựng từ toàn bộ Silver sale_order. Incremental: chỉ đọc batch giờ này và thêm ngày còn thiếu.
Ngày giữ nguyên múi giờ nguồn để khớp với date_order ở fact.
#}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='date_key',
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


{# Khoảng ngày của đơn trong batch (full refresh: mọi đơn), tính cả validity_date #}
with batch_bounds as (
    select
        min(cast(date_order as date)) as min_date,
        max(greatest(cast(date_order as date), cast(validity_date as date))) as max_date
    from {{ ref('sale_order') }}
    {{ batch_where }}
),

{# Nới khoảng để phủ cả lịch đang có, lịch luôn liên tục không hở ngày.
Fallback 2021–2026 chỉ dùng khi chưa có dữ liệu nào. #}
bounds as (
    select
        coalesce(
            {% if is_incremental() %}least(b.min_date, e.min_date){% else %}b.min_date{% endif %},
            date '2021-01-01'
        ) as min_date,
        coalesce(
            {% if is_incremental() %}greatest(b.max_date, e.max_date){% else %}b.max_date{% endif %},
            date '2026-12-31'
        ) as max_date
    from batch_bounds b
    {% if is_incremental() %}
    cross join (
        select min(full_date) as min_date, max(full_date) as max_date
        from {{ this }}
        where date_key <> -1
    ) e
    {% endif %}
),

calendar as (
    select explode(sequence(min_date, max_date, interval 1 day)) as full_date
    from bounds
),

all_dates as (
    {# Dòng unknown cho fact thiếu hoặc sai ngày #}
    select
        cast(-1 as int) as date_key,
        date '1900-01-01' as full_date,
        cast(1900 as int) as year,
        cast(1 as int) as quarter,
        'Unknown' as year_quarter,
        cast(1 as int) as month,
        'Unknown' as month_name,
        '1900-01' as year_month,
        cast(1 as int) as week_of_year,
        cast(1 as int) as day_of_week,
        'Unknown' as day_name,
        false as is_weekend
    union all
    select
        cast(date_format(full_date, 'yyyyMMdd') as int) as date_key,
        full_date,
        year(full_date) as year,
        quarter(full_date) as quarter,
        concat(cast(year(full_date) as string), '-Q', cast(quarter(full_date) as string)) as year_quarter,
        month(full_date) as month,
        date_format(full_date, 'MMMM') as month_name,
        date_format(full_date, 'yyyy-MM') as year_month,
        weekofyear(full_date) as week_of_year,
        extract(dayofweek_iso from full_date) as day_of_week,
        date_format(full_date, 'EEEE') as day_name,
        extract(dayofweek_iso from full_date) in (6, 7) as is_weekend
    from calendar
)

select * from all_dates
{% if is_incremental() %}
{# Chỉ ghi ngày chưa có #}
where date_key not in (select date_key from {{ this }})
{% endif %}
