{{ config(unique_key=["zone", "ts_utc"]) }}

-- A quarter-hour far below the zone's usual load is kept, and marked: the source sometimes
-- publishes values of a few MW for zones that use hundreds (ADR 0011).
with load as (
    select
        zone,
        ts_utc,
        load_mw,
        median(load_mw) over (
            partition by zone
            order by ts_utc
            range between interval 28 day preceding and current row
        ) as median_28_days_mw
    from {{ source("bronze", "actual_load") }}
    where {{ rows_in_window("ts_utc", history_days=28) }}
)

select
    zone,
    ts_utc,
    load_mw,
    load_mw < {{ var("suspect_load_ratio") }} * median_28_days_mw as load_suspect
from load
where {{ rows_in_window("ts_utc") }}
