{{ config(severity='warn') }}

-- Silver SLO (soft warning): Cross-table reconciliation between `sale_order` and `sale_order_line`.
-- verifies >= 90% match where `ABS(order.amount_total - COALESCE(SUM(line.price_total), 0)) <= 0.01`

--filter by order_id touched by new batch
with affected_order_ids as (
    select distinct id as order_id
    from {{ ref('sale_order') }}
    where id is not null
    {% if var('silver_processing_time', none) is not none %}
      and _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
    union
    select distinct order_id
    from {{ ref('sale_order_line') }}
    where order_id is not null
      and _processing_time = date_trunc('hour', cast('{{ var("silver_processing_time") }}' as timestamp))
    {% endif %}
),

-- use for amount_total to compare with sum(line.price_total)
latest_orders_filtered_by_affected_ids as (
    select
        o.id as order_id,
        max_by(
            o.amount_total,
            struct(o.write_date, o._processing_time, o._ingestion_ts)
        ) as amount_total
    from {{ ref('sale_order') }} o
    where exists (
        select 1
        from affected_order_ids affected
        where affected.order_id = o.id
    )
    group by o.id
),

-- dedupe line to only latest state for each id then get lines_total to compare with order.amount_total
latest_lines_filtered_by_affected_ids as (
    select
        l.id as line_id,
        max_by(
            struct(l.order_id, l.display_type, l.price_total),
            struct(l.write_date, l._processing_time, l._ingestion_ts)
        ) as latest
    from {{ ref('sale_order_line') }} l
    where exists (
        select 1
        from affected_order_ids affected
        where affected.order_id = l.order_id
    )
    group by l.id
),
order_line_totals as (
    select
        latest.order_id,
        sum(latest.price_total) as lines_total
    from latest_lines_filtered_by_affected_ids
    where latest.display_type is null
    group by latest.order_id
),

-- calculate SLI and output
reconciled as (
    select
        o.order_id,
        o.amount_total,
        coalesce(l.lines_total, cast(0 as decimal(16, 2))) as lines_total,
        case
            when abs(
                coalesce(o.amount_total, cast(0 as decimal(16, 2)))
                - coalesce(l.lines_total, cast(0 as decimal(16, 2)))
            ) <= 0.01
            then 1
            else 0
        end as is_matched
    from latest_orders_filtered_by_affected_ids o
    left join order_line_totals l
        on o.order_id = l.order_id
),

stats as (
    select
        count(*) as total_orders,
        sum(is_matched) as matched_orders
    from reconciled
)

select
    total_orders,
    matched_orders,
    round(100.0 * matched_orders / total_orders, 2) as match_pct
from stats
where total_orders > 0
  and (1.0 * matched_orders / total_orders) < 0.90
