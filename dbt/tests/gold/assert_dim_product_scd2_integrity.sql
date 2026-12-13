{{ config(severity='error') }}

-- Gold SLO: `dim_product` SCD2 integrity checks (full table)
--   1. Every row has `valid_from < valid_to`
--   2. No overlapping `[valid_from, valid_to)` intervals per `product_id`
--   3. Exactly 1 row with `is_current = true` per `product_id`
--   4. Unknown sentinel row (`product_key = '-1'`) exists

with ordered as (
    select
        product_key,
        product_id,
        valid_from,
        valid_to,
        is_current,
        lead(valid_from) over (
            partition by product_id
            order by valid_from, valid_to
        ) as next_valid_from
    from {{ ref('dim_product') }}
),

invalid_intervals as (
    select
        product_id,
        'valid_from_not_before_valid_to' as failure_reason,
        concat('product_key=', product_key, ', valid_from=', cast(valid_from as string), ', valid_to=', cast(valid_to as string)) as detail
    from ordered
    where valid_from >= valid_to
),

overlapping_intervals as (
    select
        product_id,
        'overlapping_scd2_interval' as failure_reason,
        concat('product_key=', product_key, ', valid_to=', cast(valid_to as string), ', next_valid_from=', cast(next_valid_from as string)) as detail
    from ordered
    where next_valid_from is not null
      and valid_to > next_valid_from
),

bad_current_counts as (
    select
        product_id,
        'invalid_is_current_count' as failure_reason,
        concat('current_row_count=', cast(sum(case when is_current = true then 1 else 0 end) as string)) as detail
    from ordered
    group by product_id
    having sum(case when is_current = true then 1 else 0 end) <> 1
),

missing_unknown_row as (
    select
        cast(-1 as int) as product_id,
        'missing_unknown_product_row' as failure_reason,
        'Expected sentinel row product_key = -1' as detail
    from {{ ref('dim_product') }}
    having count(case when product_key = '-1' then 1 end) = 0
)

select * from invalid_intervals
union all
select * from overlapping_intervals
union all
select * from bad_current_counts
union all
select * from missing_unknown_row
