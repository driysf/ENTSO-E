{{ config(
    lookback_days=var("meter_lookback_days"),
    events_kept_days=var("meter_events_kept_days"),
    extend_window_days=1,
    unique_key=["device_id", "day"],
    window_column="day",
) }}

-- What each device's clock did on each day it sent something, by UTC day of arrival (ADR 0013).
-- meter_readings corrects event times with it. Its window reaches a day further on each side than
-- theirs: they need the day before theirs, and the day after for events that arrived late.
{%- set window = run_window() %}
{#- The day before, for how far the offset moved since. #}
{%- set read_from = none if window.start is none else "(" ~ window.start ~ ") - interval 1 day" %}
{%- set tolerance = var("clock_tolerance_s") %}

with {{ meter_events(read_from, window.end) }},

-- Medians from histograms: an exact median keeps every value in memory, millions a day, where these
-- aggregates can spill to disk. Each bucket holds the average of its values, so the medians are
-- exact to 0.1 second and 1 minute, and exact where a bucket holds one value. Late events barely
-- move a median.
offsets as (
    select
        device_id,
        arrived_at::date as day,
        any_value(device_type) as device_type,
        any_value(zone) as zone,
        avg(raw_offset_s) as value,
        count(*) as n
    from events
    group by device_id, arrived_at::date, round(raw_offset_s, 1)
),

arrivals as (
    select device_id, arrived_at::date as day, avg(epoch(arrived_at)) as value, count(*) as n
    from events
    group by device_id, arrived_at::date, time_bucket(interval 1 minute, arrived_at)
),

device_days as (
    select
        o.device_id,
        o.day,
        o.device_type,
        o.zone,
        o.events,
        o.median as median_offset_s,
        a.median as median_arrival_s,
        {{ rome_offset_s("o.day::timestamptz + interval 12 hour") }} as rome_offset_s
    from ({{ histogram_median("offsets", ["device_type", "zone"]) }}) as o
    inner join ({{ histogram_median("arrivals") }}) as a using (device_id, day)
),

changes as (
    select
        *,
        (median_offset_s - lag(median_offset_s) over device)
            / date_diff('day', lag(day) over device, day) as offset_change_s
    from device_days
    window device as (partition by device_id order by day)
)

select
    device_id,
    device_type,
    zone,
    day,
    events,
    median_offset_s,
    median_arrival_s,
    offset_change_s,
    case
        when abs(median_offset_s - rome_offset_s) <= {{ tolerance }} then 'local_time'
        when abs(median_offset_s) <= {{ tolerance }} then 'ok'
        when abs(offset_change_s) > {{ var("drift_s") }} then 'drifting'
        else 'offset'
    end as clock_status
from changes
where {{ rows_in_window("day") }}
