{{ config(severity="warn") }}

-- Rows inside a gap of reference/source_gaps.csv: the source has filled it since, and the gap can
-- be removed from the file.
with gaps as (
    select * from {{ ref("source_gaps") }}
),

rows_in_gaps as (
    select 'generation_per_type' as dataset, zone, ts_utc from {{ ref("generation_15min") }}
    union all
    select 'actual_load', zone, ts_utc from {{ ref("actual_load_15min") }}
    union all
    select 'day_ahead_prices', zone, ts_utc from {{ ref("day_ahead_prices_15min") }}
)

select
    gaps.dataset,
    gaps.zone,
    gaps.first_ts_utc,
    count(distinct rows_in_gaps.ts_utc) as quarters_now_present
from gaps
inner join rows_in_gaps
    on
        rows_in_gaps.dataset = gaps.dataset
        and gaps.zone in ('*', rows_in_gaps.zone)
        and rows_in_gaps.ts_utc >= gaps.first_ts_utc
        and rows_in_gaps.ts_utc < gaps.end_ts_utc
group by all
