{#
  The CTEs `events`: every meter and inverter event that arrived in [read_from, read_to) once, from
  the on-time and the quarantine tables (ADR 0013). Either bound may be none.
#}
{% macro meter_events(read_from, read_to) -%}
{#- As a uuid, which the contract guarantees: 16 bytes instead of a 36-character string to sort. #}
{%- set columns %}
        event_id::uuid as event_id,
        device_id,
        device_type,
        zone,
        event_time as event_time_raw,
        power_w,
        energy_import_wh,
        energy_export_wh,
        energy_generated_wh,
        arrived_at,
        epoch(event_time) - epoch(arrived_at) as raw_offset_s
{%- endset %}

{#- Not materialized: these CTEs are read more than once, and holding millions of rows in memory
  costs more than scanning the files again. #}
on_time as not materialized (
    select {{ columns }}, 'readings' as source, null::varchar as quarantine_reason
    from {{ source("bronze", "meter_readings") }}
    where true
        {%- if read_from %} and arrived_at >= {{ read_from }}{% endif %}
        {%- if read_to %} and arrived_at < {{ read_to }}{% endif %}
        {#- On-time events lie within 2 hours of their arrival, and that table is split by event day. #}
        {%- if read_from %} and event_time >= {{ read_from }} - interval 2 hour{% endif %}
        {%- if read_to %} and event_time < {{ read_to }} + interval 5 minute{% endif %}
),

-- The stream job keeps each event once in the on-time table, but copies that arrived too late are
-- quarantined, next to their original or to each other (ADR 0010). Of copies, the first to arrive
-- stays. Quarantine is small, so the copies are found from its side.
quarantine as (
    select {{ columns }}, 'quarantine' as source, reason as quarantine_reason
    from {{ source("bronze", "meter_readings_quarantine") }}
    where true
        {%- if read_from %} and arrived_at >= {{ read_from }}{% endif %}
        {%- if read_to %} and arrived_at < {{ read_to }}{% endif %}
    qualify row_number() over (
        partition by event_id order by arrived_at, kafka_partition, kafka_offset
    ) = 1
),

in_both as (
    select q.event_id, q.arrived_at < r.arrived_at as quarantined_first
    from quarantine as q
    inner join on_time as r on r.event_id = q.event_id
),

events as not materialized (
    select * from on_time
    where event_id not in (select event_id from in_both where quarantined_first)
    union all
    select * from quarantine
    where event_id not in (select event_id from in_both where not quarantined_first)
)
{%- endmacro %}
