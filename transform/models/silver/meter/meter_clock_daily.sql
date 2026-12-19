{{ config(
    lookback_days=var("meter_lookback_days"),
    events_kept_days=var("meter_events_kept_days"),
    unique_key=["device_id", "day"],
    window_column="day",
) }}

-- What each device's clock did on each day it sent something, and how its events were corrected
-- (ADR 0013). A day is the UTC day of arrival, as in meter_readings.
select
    device_id,
    any_value(device_type) as device_type,
    any_value(zone) as zone,
    arrived_at::date as day,
    count(*) as events,
    any_value(device_day_offset_s) as median_offset_s,
    any_value(clock_status) as clock_status,
    count(*) filter (where correction_method != 'none') as corrected_events,
    min(clock_correction_s) as min_correction_s,
    max(clock_correction_s) as max_correction_s
from {{ ref("meter_readings") }}
where {{ rows_in_window("arrived_at") }}
group by device_id, arrived_at::date
