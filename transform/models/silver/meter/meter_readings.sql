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

with {{ meter_events(read_from, read_to) }},

-- The clocks of the days that the events arrived on. Where each day's median sits on the device's
-- own clock, for the interpolation; a day whose clock was right counts as 0, and days of local
-- time are left out of the line.
clocks as (
    select
        *,
        lag(anchor_s ignore nulls) over device as prev_anchor_s,
        lag(anchor_offset_s ignore nulls) over device as prev_anchor_offset_s,
        lead(anchor_s ignore nulls) over device as next_anchor_s,
        lead(anchor_offset_s ignore nulls) over device as next_anchor_offset_s
    from (
        select
            device_id,
            day,
            median_offset_s,
            clock_status,
            case clock_status
                when 'local_time' then null
                when 'ok' then 0
                else median_offset_s
            end as anchor_offset_s,
            median_arrival_s + anchor_offset_s as anchor_s
        from {{ ref("meter_clock_daily") }}
        where true
            {%- if read_from %} and day >= ({{ read_from }})::date - 1{% endif %}
            {%- if read_to %} and day <= ({{ read_to }})::date{% endif %}
    )
    window device as (partition by device_id order by day)
),

corrected as not materialized (
    select
        e.* exclude (raw_offset_s),
        c.clock_status,
        c.median_offset_s as device_day_offset_s,
        round(case
            when c.clock_status = 'local_time'
                then {{ local_time_offset_s("e.event_time_raw", "e.arrived_at", "c.median_offset_s") }}
            else coalesce({{ interpolated_offset_s(
                "epoch(e.event_time_raw)", "c.anchor_s", "c.anchor_offset_s",
                "c.prev_anchor_s", "c.prev_anchor_offset_s", "c.next_anchor_s", "c.next_anchor_offset_s"
            ) }}, 0)
        end, 3) as clock_correction_s
    from events as e
    -- One row per device and day: the small side, which the hash join is built from.
    inner join clocks as c on c.device_id = e.device_id and c.day = e.arrived_at::date
),

timed as not materialized (
    select *, event_time_raw - to_seconds(clock_correction_s) as event_time_utc
    from corrected
),

-- Each device's last reading before the window, by corrected time: all that the first delta in the
-- window needs, and much cheaper than sorting the whole day before.
{%- set before = "event_time_utc < " ~ window.start if window.start is not none else "false" %}
before_window as (
    select
        device_id,
        arg_max(
            {
                'event_id': event_id,
                'energy_import_wh': energy_import_wh,
                'energy_export_wh': energy_export_wh,
                'energy_generated_wh': energy_generated_wh,
            },
            (event_time_utc, event_id)
        ) as last,
        max(event_time_utc) as event_time_utc
    from timed
    where {{ before }}
    group by device_id
),

-- The previous reading of the same device, by corrected time.
previous as (
    select
        *,
        lag(energy_import_wh) over device as prev_import_wh,
        lag(energy_export_wh) over device as prev_export_wh,
        lag(energy_generated_wh) over device as prev_generated_wh,
        lag(event_id) over device is null as first_reading
    from (
        select *, false as before_window from timed
        where {{ rows_in_window("event_time_utc") }}
        union all by name
        select device_id, event_time_utc, unnest(last), true as before_window
        from before_window
    )
    window device as (partition by device_id order by event_time_utc, event_id)
)

select
    p.event_id::varchar as event_id,
    p.device_id,
    p.device_type,
    coalesce(d.zone, p.zone) as zone,
    d.site_id,
    d.device_id is null as unknown_device,
    p.event_time_utc,
    p.event_time_raw,
    p.clock_correction_s,
    case
        when p.clock_correction_s = 0 then 'none'
        when p.clock_status = 'local_time' then 'local_time'
        else 'median_offset'
    end as correction_method,
    p.clock_status,
    p.device_day_offset_s,
    p.arrived_at,
    p.source,
    p.quarantine_reason,
    p.power_w,
    p.energy_import_wh,
    p.energy_export_wh,
    p.energy_generated_wh,
    -- After a reset the register counts again from 0, so its value is the energy since then.
    case when p.energy_import_wh < p.prev_import_wh then p.energy_import_wh
        else p.energy_import_wh - p.prev_import_wh end as delta_import_wh,
    case when p.energy_export_wh < p.prev_export_wh then p.energy_export_wh
        else p.energy_export_wh - p.prev_export_wh end as delta_export_wh,
    case when p.energy_generated_wh < p.prev_generated_wh then p.energy_generated_wh
        else p.energy_generated_wh - p.prev_generated_wh end as delta_generated_wh,
    coalesce(p.energy_import_wh < p.prev_import_wh, false)
        or coalesce(p.energy_export_wh < p.prev_export_wh, false)
        or coalesce(p.energy_generated_wh < p.prev_generated_wh, false) as counter_reset,
    p.first_reading
from previous as p
left join {{ source("reference", "devices") }} as d on d.device_id = p.device_id
where not p.before_window
