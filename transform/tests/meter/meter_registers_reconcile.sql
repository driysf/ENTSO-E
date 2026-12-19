-- Per device and day, the deltas add up to how far each register moved since the day before:
-- nothing lost or counted twice. Days with a reset, or without a reading the day before, are
-- left out: a reset loses what the register held.
with days as (
    select
        device_id,
        event_time_utc::date as day,
        arg_max(energy_import_wh, event_time_utc) as last_import_wh,
        arg_max(energy_export_wh, event_time_utc) as last_export_wh,
        arg_max(energy_generated_wh, event_time_utc) as last_generated_wh,
        sum(delta_import_wh) as import_wh,
        sum(delta_export_wh) as export_wh,
        sum(delta_generated_wh) as generated_wh,
        bool_or(counter_reset) as reset
    from {{ ref("meter_readings") }}
    where event_time_utc >= {{ meter_test_start() }} - interval 1 day
    group by all
),

compared as (
    select
        *,
        lag(day) over device as prev_day,
        lag(last_import_wh) over device as prev_import_wh,
        lag(last_export_wh) over device as prev_export_wh,
        lag(last_generated_wh) over device as prev_generated_wh
    from days
    window device as (partition by device_id order by day)
)

select device_id, day, import_wh, last_import_wh - prev_import_wh as moved_import_wh,
    export_wh, last_export_wh - prev_export_wh as moved_export_wh,
    generated_wh, last_generated_wh - prev_generated_wh as moved_generated_wh
from compared
where day >= {{ meter_test_start() }}
    and prev_day = day - 1
    and not reset
    and (import_wh is distinct from last_import_wh - prev_import_wh
        or export_wh is distinct from last_export_wh - prev_export_wh
        or generated_wh is distinct from last_generated_wh - prev_generated_wh)
