{{ config(
    lookback_days=var("meter_lookback_days"),
    events_kept_days=var("meter_events_kept_days"),
    unique_key=["event_id"],
    window_column="event_time_utc",
) }}

-- Every meter and inverter event once, on time or quarantined, with its clock corrected and the
-- energy since the device's previous reading (ADR 0013).
{%- set window = run_window() %}
{#- One day earlier for each device's previous reading; one day later for late events. #}
{%- set read_from = none if window.start is none else "(" ~ window.start ~ ") - interval 1 day" %}
{%- set read_to = none if window.end is none else "(" ~ window.end ~ ") + interval 1 day" %}
{%- set tolerance = var("clock_tolerance_s") %}

with arrived as (
    {%- for table in ["meter_readings", "meter_readings_quarantine"] %}
    {% if not loop.first %}union all{% endif %}
    select
        event_id,
        device_id,
        device_type,
        zone,
        event_time as event_time_raw,
        power_w,
        energy_import_wh,
        energy_export_wh,
        energy_generated_wh,
        arrived_at,
        kafka_partition,
        kafka_offset,
        '{{ "readings" if loop.first else "quarantine" }}' as source,
        {{ "null" if loop.first else "reason" }}::varchar as quarantine_reason
    from {{ source("bronze", table) }}
    where true
        {%- if read_from %} and arrived_at >= {{ read_from }}{% endif %}
        {%- if read_to %} and arrived_at < {{ read_to }}{% endif %}
        {#- On-time events lie within 2 hours of their arrival, and that table is split by event day. #}
        {%- if loop.first and read_from %} and event_time >= {{ read_from }} - interval 2 hour{% endif %}
        {%- if loop.first and read_to %} and event_time < {{ read_to }} + interval 5 minute{% endif %}
    {%- endfor %}
),

-- A copy can land in both tables, for example an on-time original and a late copy.
events as (
    select
        * exclude (kafka_partition, kafka_offset),
        epoch(event_time_raw) - epoch(arrived_at) as raw_offset_s
    from arrived
    qualify row_number() over (
        partition by event_id order by arrived_at, kafka_partition, kafka_offset
    ) = 1
),

-- What each device's clock did on each day it sent something: late events barely move a median.
device_days as (
    select
        device_id,
        arrived_at::date as arrival_day,
        median(raw_offset_s) as median_offset_s,
        median(epoch(arrived_at)) as median_arrival_s,
        {{ rome_offset_s("arrived_at::date::timestamptz + interval 12 hour") }} as rome_offset_s
    from events
    group by all
),

clocks as (
    select
        *,
        case
            when abs(median_offset_s - rome_offset_s) <= {{ tolerance }} then 'local_time'
            when abs(median_offset_s) <= {{ tolerance }} then 'ok'
            when abs(offset_change_s) > {{ var("drift_s") }} then 'drifting'
            else 'offset'
        end as clock_status
    from (
        select
            *,
            (median_offset_s - lag(median_offset_s) over device)
                / date_diff('day', lag(arrival_day) over device, arrival_day) as offset_change_s
        from device_days
        window device as (partition by device_id order by arrival_day)
    )
),

-- Where each day's median sits on the device's own clock, for the interpolation.
anchors as (
    select
        *,
        lag(anchor_s) over device as prev_anchor_s,
        lag(anchor_offset_s) over device as prev_anchor_offset_s,
        lead(anchor_s) over device as next_anchor_s,
        lead(anchor_offset_s) over device as next_anchor_offset_s
    from (
        select
            *,
            case when clock_status in ('drifting', 'offset') then median_offset_s else 0 end
                as anchor_offset_s,
            median_arrival_s
                + case when clock_status in ('drifting', 'offset') then median_offset_s else 0 end
                as anchor_s
        from clocks
        where clock_status != 'local_time'
    )
    window device as (partition by device_id order by arrival_day)
),

corrected as (
    select
        e.*,
        c.clock_status,
        c.median_offset_s as device_day_offset_s,
        round(case
            when c.clock_status = 'local_time'
                then {{ local_time_offset_s("e.event_time_raw", "e.arrived_at", "c.median_offset_s") }}
            else coalesce({{ interpolated_offset_s(
                "epoch(e.event_time_raw)", "a.anchor_s", "a.anchor_offset_s",
                "a.prev_anchor_s", "a.prev_anchor_offset_s", "a.next_anchor_s", "a.next_anchor_offset_s"
            ) }}, 0)
        end, 3) as clock_correction_s
    from events as e
    inner join clocks as c
        on c.device_id = e.device_id and c.arrival_day = e.arrived_at::date
    left join anchors as a
        on a.device_id = e.device_id and a.arrival_day = e.arrived_at::date
),

with_devices as (
    select
        c.* exclude (zone, raw_offset_s),
        coalesce(d.zone, c.zone) as zone,
        d.site_id,
        d.device_id is null as unknown_device,
        c.event_time_raw - to_seconds(c.clock_correction_s) as event_time_utc,
        case
            when c.clock_correction_s = 0 then 'none'
            when c.clock_status = 'local_time' then 'local_time'
            else 'median_offset'
        end as correction_method
    from corrected as c
    left join {{ source("reference", "devices") }} as d on d.device_id = c.device_id
),

-- The previous reading of the same device, by corrected time.
previous as (
    select
        *,
        lag(energy_import_wh) over device as prev_import_wh,
        lag(energy_export_wh) over device as prev_export_wh,
        lag(energy_generated_wh) over device as prev_generated_wh,
        lag(event_id) over device is null as first_reading
    from with_devices
    window device as (partition by device_id order by event_time_utc, event_id)
)

select
    event_id,
    device_id,
    device_type,
    zone,
    site_id,
    unknown_device,
    event_time_utc,
    event_time_raw,
    clock_correction_s,
    correction_method,
    clock_status,
    device_day_offset_s,
    arrived_at,
    source,
    quarantine_reason,
    power_w,
    energy_import_wh,
    energy_export_wh,
    energy_generated_wh,
    -- After a reset the register counts again from 0, so its value is the energy since then.
    case when energy_import_wh < prev_import_wh then energy_import_wh
        else energy_import_wh - prev_import_wh end as delta_import_wh,
    case when energy_export_wh < prev_export_wh then energy_export_wh
        else energy_export_wh - prev_export_wh end as delta_export_wh,
    case when energy_generated_wh < prev_generated_wh then energy_generated_wh
        else energy_generated_wh - prev_generated_wh end as delta_generated_wh,
    coalesce(energy_import_wh < prev_import_wh, false)
        or coalesce(energy_export_wh < prev_export_wh, false)
        or coalesce(energy_generated_wh < prev_generated_wh, false) as counter_reset,
    first_reading
from previous
where {{ rows_in_window("event_time_utc") }}
