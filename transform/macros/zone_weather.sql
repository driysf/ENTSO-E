{#
  Turns point readings into one row per zone and hour. ADR 0007 explains the method.

  `keys` are the columns that identify a series besides the zone, such as lead_days.
#}
{% macro zone_weather(readings, keys=[]) %}
{%- set series = ["zone"] + keys -%}
with points as (
    select
        *,
        count(*) over (partition by zone) as zone_points
    from {{ ref("weather_points") }}
),

readings as (
    select
        {% for key in keys %}readings.{{ key }},
        {% endfor -%}
        readings.ts_utc,
        readings.temperature_c,
        readings.wind_speed_10m_ms,
        readings.wind_speed_100m_ms,
        readings.shortwave_radiation_wm2,
        readings.cloud_cover_pct,
        points.*
    from {{ readings }} as readings
    inner join points using (zone, latitude, longitude)
    {% if not is_rebuild() -%}
    where readings.ts_utc >= {{ window_start() }}
    {%- endif %}
),

-- A row describes the hour that starts at ts_utc. The sources give instant values at the start
-- of each hour, and radiation as the mean of the hour before, so both need the next reading.
point_hours as (
    select
        {{ series | join(", ") }},
        ts_utc,
        zone_points,
        wind_weight,
        solar_weight,
        (temperature_c + lead(temperature_c) over next_reading) / 2 as temperature_c,
        (wind_speed_10m_ms + lead(wind_speed_10m_ms) over next_reading) / 2 as wind_speed_10m_ms,
        (wind_speed_100m_ms + lead(wind_speed_100m_ms) over next_reading) / 2 as wind_speed_100m_ms,
        (wind_speed_100m_ms ^ 3 + lead(wind_speed_100m_ms) over next_reading ^ 3) / 2
            as wind_speed_100m_cubed_m3s3,
        lead(shortwave_radiation_wm2) over next_reading as shortwave_radiation_wm2,
        (cloud_cover_pct + lead(cloud_cover_pct) over next_reading) / 2 as cloud_cover_pct
    from readings
    window next_reading as (
        partition by {{ series | join(", ") }}, latitude, longitude
        order by ts_utc
    )
    qualify lead(ts_utc) over next_reading = ts_utc + interval 1 hour
)

select
    {{ series | join(", ") }},
    ts_utc,
    avg(temperature_c) as temperature_c,
    {{ weighted_mean("wind_speed_10m_ms", "wind_weight") }},
    {{ weighted_mean("wind_speed_100m_ms", "wind_weight") }},
    {{ weighted_mean("wind_speed_100m_cubed_m3s3", "wind_weight") }},
    {{ weighted_mean("shortwave_radiation_wm2", "solar_weight") }},
    {{ weighted_mean("cloud_cover_pct", "solar_weight") }}
from point_hours
group by {{ series | join(", ") }}, ts_utc
-- All points or nothing: a mean over fewer points would not be comparable with the other hours.
having count(*) = any_value(zone_points)
{% endmacro %}


{% macro weighted_mean(column, weight) -%}
sum({{ column }} * {{ weight }}) / sum({{ weight }}) as {{ column }}
{%- endmacro %}
