{#
FACT_SALES: accumulating snapshot, 1 dòng / đơn hàng (unique_key = order_id).
Luồng: KÉO (event đơn + dòng hàng giờ này, dòng Gold hiện tại của cùng đơn) -> GỘP (bản mới nhất + mốc)
-> GẮN KEY theo order_date -> SO SÁNH với Gold -> MERGE.

- Bản mới nhất chọn theo THỨ TỰ NẠP (_ingestion_ts = giờ thật Bronze đọc), không theo write_date:
  Bronze chụp trạng thái DB nên bản nạp sau luôn mới hơn, kể cả khi write_date nhỏ hơn.
  Không dùng _processing_time để xếp: backfill giờ cũ gắn _processing_time cũ cho trạng thái hiện tại.
- Mốc: draft_at = create_date của đơn. sent/sale/cancelled_at = write_date của bản NẠP SỚM NHẤT ở state đó,
  ưu tiên DÒNG HÀNG (Odoo ghi lại mọi dòng đúng lúc đơn đổi state); đơn không có dòng hàng thì lấy từ đơn.
  Không dùng min/least: một write_date bị lùi sẽ kéo mốc sớm sai.
  Mốc đặt MỘT LẦN: Gold đã có thì giữ, batch chỉ điền mốc còn trống -> incremental = full refresh.
- Key chỉ được tra lại khi đơn có event mới (không rekey đơn cũ khi dim đổi lịch sử).
#}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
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

with

-- 1. KÉO: Silver của giờ này
sale_order_batch as (
    select * from {{ ref('sale_order') }}
    {{ batch_where }}
),

sale_order_line_batch as (
    select * from {{ ref('sale_order_line') }}
    {{ batch_where }}
),

-- 1. KÉO: event đơn hàng trong giờ này, đổi sang cột fact
order_events as (
    select
        cast(id as int) as order_id,
        order_name as order_number,
        cast(partner_id as int) as customer_id,
        date_order as order_date,
        state as order_state,
        1 as order_count,
        amount_untaxed as subtotal_amount,
        amount_tax as tax_amount,
        amount_total as total_amount,
        create_date,
        write_date,
        _ingestion_run_id as source_ingestion_run_id,
        _processing_time as source_processing_time,
        _ingestion_ts as source_ingestion_ts,
        _silver_processed_at as silver_processed_at,
        _silver_model_name as silver_model_name
    from sale_order_batch
    where id is not null
),

-- 1. KÉO: mốc từ dòng hàng trong giờ này: write_date của bản nạp sớm nhất ở từng state
--    (cùng lần nạp thì lấy write_date nhỏ nhất; full refresh: toàn bộ Silver nên cũng ra bản nạp sớm nhất)
line_milestones as (
    select
        cast(order_id as int) as order_id,
        min_by(write_date, struct(_ingestion_ts, write_date)) filter (where state = 'sent')   as sent_at,
        min_by(write_date, struct(_ingestion_ts, write_date)) filter (where state = 'sale')   as sale_at,
        min_by(write_date, struct(_ingestion_ts, write_date)) filter (where state = 'cancel') as cancelled_at
    from sale_order_line_batch
    where order_id is not null
    group by cast(order_id as int)
),

-- mốc từ chính event đơn, chỉ dùng khi đơn không có dòng hàng trong batch
order_milestones as (
    select
        order_id,
        min(create_date) as draft_at,
        min_by(write_date, struct(source_ingestion_ts, write_date)) filter (where order_state = 'sent')   as sent_at,
        min_by(write_date, struct(source_ingestion_ts, write_date)) filter (where order_state = 'sale')   as sale_at,
        min_by(write_date, struct(source_ingestion_ts, write_date)) filter (where order_state = 'cancel') as cancelled_at
    from order_events
    group by order_id
),

-- đơn cần xử lý: có event đơn hoặc có dòng hàng đổi trong giờ này
batch_ids as (
    select order_id from order_events
    union
    select order_id from line_milestones
),

-- mốc của batch: ưu tiên dòng hàng, đơn không có dòng hàng ở state đó thì lấy từ đơn
batch_milestones as (
    select
        b.order_id,
        o.draft_at,
        coalesce(l.sent_at, o.sent_at) as sent_at,
        coalesce(l.sale_at, o.sale_at) as sale_at,
        coalesce(l.cancelled_at, o.cancelled_at) as cancelled_at
    from batch_ids b
    left join line_milestones l on l.order_id = b.order_id
    left join order_milestones o on o.order_id = b.order_id
),

-- 1. KÉO: + dòng Gold hiện tại của các đơn đó
candidates as (
    select
        order_id, order_number, customer_id, order_date, order_state, order_count,
        subtotal_amount, tax_amount, total_amount, write_date,
        source_ingestion_run_id, source_processing_time, source_ingestion_ts,
        silver_processed_at, silver_model_name,
        true as is_from_batch
    from order_events

    {% if is_incremental() %}
    union all

    select
        order_id, order_number, customer_id, order_date, order_state, order_count,
        subtotal_amount, tax_amount, total_amount, write_date,
        source_ingestion_run_id, source_processing_time, source_ingestion_ts,
        silver_processed_at, silver_model_name,
        false as is_from_batch
    from {{ this }}
    where order_id in (select order_id from batch_ids)
    {% endif %}
),

-- 2. GỘP: bản mới nhất theo thứ tự nạp
candidates_ranked as (
    select
        *,
        row_number() over (
            partition by order_id
            order by source_ingestion_ts desc, is_from_batch desc, write_date desc
        ) as rn
    from candidates
),

latest as (
    select * from candidates_ranked
    where rn = 1
),

-- 2. GỘP: mốc của batch + mốc Gold hiện tại của cùng đơn
milestone_candidates as (
    select order_id, draft_at, sent_at, sale_at, cancelled_at, false as is_gold
    from batch_milestones

    {% if is_incremental() %}
    union all

    select order_id, draft_at, sent_at, sale_at, cancelled_at, true as is_gold
    from {{ this }}
    where order_id in (select order_id from batch_ids)
    {% endif %}
),

-- 2. GỘP: mốc đặt một lần - Gold đã có (bản nạp sớm hơn) thì giữ, không có mới lấy từ batch
milestones as (
    select
        order_id,
        coalesce(max(case when is_gold then draft_at end),     min(draft_at))     as draft_at,
        coalesce(max(case when is_gold then sent_at end),      min(sent_at))      as sent_at,
        coalesce(max(case when is_gold then sale_at end),      min(sale_at))      as sale_at,
        coalesce(max(case when is_gold then cancelled_at end), min(cancelled_at)) as cancelled_at
    from milestone_candidates
    group by order_id
),

-- 3. GẮN KEY: date_key, customer_key theo ngày đặt hàng
desired as (
    select
        l.order_id,
        l.order_number,
        coalesce(d.date_key, -1) as date_key,
        coalesce(c.customer_key, '-1') as customer_key,
        l.customer_id,
        l.order_date,
        l.order_state,
        l.order_count,
        l.subtotal_amount,
        l.tax_amount,
        l.total_amount,
        m.draft_at,
        m.sent_at,
        m.sale_at,
        m.cancelled_at,
        l.write_date,
        l.source_ingestion_run_id,
        l.source_processing_time,
        l.source_ingestion_ts,
        l.silver_processed_at,
        l.silver_model_name
    from latest l
    inner join milestones m
        on m.order_id = l.order_id
    left join {{ ref('dim_customer') }} c
        on c.customer_id = l.customer_id
       and l.order_date >= c.valid_from
       and l.order_date < c.valid_to
    left join {{ ref('dim_date') }} d
        on d.full_date = cast(l.order_date as date)
)

{% if is_incremental() %}

-- 4. SO SÁNH: chỉ giữ đơn chưa có trong Gold hoặc khác Gold (không so lineage)
-- 5. CẬP NHẬT: dbt MERGE các dòng này theo order_id
select t.*
from desired t
left join {{ this }} g
    on g.order_id = t.order_id
where g.order_id is null                     -- đơn mới
   or not (                                  -- đơn đã có nhưng đổi
        g.order_number <=> t.order_number
    and g.date_key <=> t.date_key
    and g.customer_key <=> t.customer_key
    and g.customer_id <=> t.customer_id
    and g.order_date <=> t.order_date
    and g.order_state <=> t.order_state
    and g.order_count <=> t.order_count
    and g.subtotal_amount <=> t.subtotal_amount
    and g.tax_amount <=> t.tax_amount
    and g.total_amount <=> t.total_amount
    and g.draft_at <=> t.draft_at
    and g.sent_at <=> t.sent_at
    and g.sale_at <=> t.sale_at
    and g.cancelled_at <=> t.cancelled_at
    and g.write_date <=> t.write_date
   )

{% else %}

select * from desired

{% endif %}
