{#
  Every zone has 24 rows for every UTC day between the first and the last day in bronze.

  The most recent days are left out, counted back from the last day in bronze: an hour needs the
  next reading, so the last day always ends at 22:00. Days and zones without any row fail too.
  Failures on old days usually mean that they were loaded late and need `full_rebuild: true`.

  A run with `start_day` and `end_day` only checks those days: others may be waiting for their turn.
  `keys` are the columns that identify a series besides the zone.
#}
{% test complete_days(model, bronze, keys=[], skip_recent_days=2) %}
with days as (
    select unnest(generate_series(
        min(ts_utc)::date,
        max(ts_utc)::date - {{ skip_recent_days }},
        interval 1 day
    ))::date as day
    from {{ bronze }}
),

series as (
    select *
    from (select distinct zone from {{ ref("weather_points") }})
    {% for key in keys -%}
    cross join (select distinct {{ key }} from {{ bronze }})
    {% endfor %}
),

hours as (
    select
        zone,
        {% for key in keys %}{{ key }}, {% endfor %}
        ts_utc::date as day,
        count(*) as hours
    from {{ model }}
    group by all
)

select
    series.*,
    days.day,
    coalesce(hours.hours, 0) as hours
from series
cross join days
left join hours using (zone, {% for key in keys %}{{ key }}, {% endfor %}day)
where
    coalesce(hours.hours, 0) <> 24
    {% if var("start_day") is not none -%}
    and days.day between date '{{ var("start_day") }}' and date '{{ var("end_day") }}'
    {%- endif %}
{% endtest %}
