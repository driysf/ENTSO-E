-- Every flag and correction follows from the data: a reset from a register that went down, a
-- clock status from the day's median offset, a correction method from the status (ADR 0013).
with readings as (
    select
        *,
        lag(energy_import_wh) over device as prev_import_wh,
        lag(energy_export_wh) over device as prev_export_wh,
        lag(energy_generated_wh) over device as prev_generated_wh
    from {{ ref("meter_readings") }}
    where event_time_utc >= {{ meter_test_start() }} - interval 1 day
    window device as (partition by device_id order by event_time_utc, event_id)
)

select event_id as what, 'counter_reset does not match the registers' as problem
from readings
where event_time_utc >= {{ meter_test_start() }}
    and counter_reset != (
        coalesce(energy_import_wh < prev_import_wh, false)
        or coalesce(energy_export_wh < prev_export_wh, false)
        or coalesce(energy_generated_wh < prev_generated_wh, false)
    )

union all
select event_id, 'correction_method does not match the correction or the clock'
from readings
where event_time_utc >= {{ meter_test_start() }}
    and not case correction_method
        when 'none' then clock_correction_s = 0
        when 'local_time' then clock_status = 'local_time'
        when 'median_offset' then clock_status != 'local_time' and clock_correction_s != 0
        else false
    end

union all
select device_id || ' ' || day, 'clock_status does not match the median offset'
from {{ ref("meter_clock_daily") }}
where day >= {{ meter_test_start() }}
    and not case clock_status
        when 'local_time' then abs(median_offset_s - {{ rome_offset_s("day::timestamptz + interval 12 hour") }})
            <= {{ var("clock_tolerance_s") }}
        when 'ok' then abs(median_offset_s) <= {{ var("clock_tolerance_s") }}
        when 'drifting' then abs(median_offset_s) > {{ var("clock_tolerance_s") }}
        when 'offset' then abs(median_offset_s) > {{ var("clock_tolerance_s") }}
        else false
    end
