{{ config(unique_key=["zone", "ts_utc", "production_type"]) }}

-- One row per production type and quarter-hour, with what it generated and what it consumed.
-- Storage does one or the other in a quarter-hour; other types consume a little, for example to
-- run when idle (ADR 0011).
select
    zone,
    ts_utc,
    production_type,
    coalesce(sum(quantity_mw) filter (where direction = 'generation'), 0) as generation_mw,
    coalesce(sum(quantity_mw) filter (where direction = 'consumption'), 0) as consumption_mw
from {{ source("bronze", "generation_per_type") }}
where {{ rows_in_window("ts_utc") }}
group by zone, ts_utc, production_type
