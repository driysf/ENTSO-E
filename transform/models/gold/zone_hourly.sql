{{ config(unique_key=["zone", "ts_utc"]) }}

-- One row per zone and UTC hour. A value is the mean of the hour's four quarter-hours, so MW equal
-- MWh. An hour that lacks a quarter-hour gets no value, and the *_quarters_present columns say why
-- (ADR 0011).
{%- set generation_columns = [
    "generation_mw", "renewable_mw", "wind_mw", "solar_mw",
    "storage_generation_mw", "storage_consumption_mw", "other_consumption_mw",
] %}

with prices as (
    select
        zone,
        date_trunc('hour', ts_utc) as ts_utc,
        count(*) as quarters,
        avg(price_eur_mwh) as price_eur_mwh
    from {{ ref("day_ahead_prices_15min") }}
    where {{ rows_in_window("ts_utc") }}
    group by all
),

load as (
    select
        zone,
        date_trunc('hour', ts_utc) as ts_utc,
        count(*) as quarters,
        avg(load_mw) as load_mw,
        bool_or(load_suspect) as load_suspect
    from {{ ref("actual_load_15min") }}
    where {{ rows_in_window("ts_utc") }}
    group by all
),

generation_quarters as (
    select
        generation.zone,
        generation.ts_utc,
        -- Storage gives back energy that was generated before, so it is not generation here.
        sum(generation.generation_mw) filter (where not types.is_storage) as generation_mw,
        sum(generation.generation_mw * types.renewable_fraction) as renewable_mw,
        sum(generation.generation_mw) filter (where types.fuel_group = 'wind') as wind_mw,
        sum(generation.generation_mw) filter (where types.fuel_group = 'solar') as solar_mw,
        sum(generation.generation_mw) filter (where types.is_storage) as storage_generation_mw,
        sum(generation.consumption_mw) filter (where types.is_storage) as storage_consumption_mw,
        sum(generation.consumption_mw) filter (where not types.is_storage) as other_consumption_mw
    from {{ ref("generation_15min") }} as generation
    inner join {{ ref("production_types") }} as types on generation.production_type = types.code
    where {{ rows_in_window("generation.ts_utc") }}
    group by all
),

generation as (
    select
        zone,
        date_trunc('hour', ts_utc) as ts_utc,
        count(*) as quarters,
        {%- for column in generation_columns %}
        avg(coalesce({{ column }}, 0)) as {{ column }}{{ "," if not loop.last }}
        {%- endfor %}
    from generation_quarters
    group by all
),

weather as (
    select *
    from {{ ref("weather_observed_hourly") }}
    where {{ rows_in_window("ts_utc") }}
),

hours as (
    select zone, ts_utc from prices
    union
    select zone, ts_utc from load
    union
    select zone, ts_utc from generation
),

hourly as (
    select
        hours.zone,
        hours.ts_utc,
        coalesce(prices.quarters, 0) as price_quarters_present,
        case when prices.quarters = 4 then prices.price_eur_mwh end as price_eur_mwh,
        coalesce(load.quarters, 0) as load_quarters_present,
        case when load.quarters = 4 then load.load_mw end as load_mw,
        coalesce(load.load_suspect, false) as load_suspect,
        coalesce(generation.quarters, 0) as generation_quarters_present,
        {%- for column in generation_columns %}
        case when generation.quarters = 4 then generation.{{ column }} end as {{ column }},
        {%- endfor %}
        weather.temperature_c,
        weather.wind_speed_100m_ms,
        weather.wind_speed_100m_cubed_m3s3,
        weather.shortwave_radiation_wm2,
        weather.cloud_cover_pct
    from hours
    left join prices using (zone, ts_utc)
    left join load using (zone, ts_utc)
    left join generation using (zone, ts_utc)
    left join weather using (zone, ts_utc)
)

select
    zone,
    ts_utc,
    timezone('Europe/Rome', ts_utc) as ts_local,
    timezone('Europe/Rome', ts_utc)::date as local_date,
    price_quarters_present,
    price_eur_mwh,
    load_quarters_present,
    load_mw,
    load_suspect,
    generation_quarters_present,
    {%- for column in generation_columns %}
    {{ column }},
    {%- endfor %}
    renewable_mw / nullif(generation_mw, 0) as renewable_share,
    renewable_mw / nullif(load_mw, 0) as renewable_share_of_load,
    load_mw - wind_mw - solar_mw as residual_load_mw,
    temperature_c,
    wind_speed_100m_ms,
    wind_speed_100m_cubed_m3s3,
    shortwave_radiation_wm2,
    cloud_cover_pct
from hourly
