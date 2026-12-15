{#
  Every zone has the 96 quarter-hours of every UTC day between the first and the last day in bronze,
  except the times that `source_gaps` lists for `dataset`. Exact everywhere else, so any new hole
  fails. The warning test `source_gaps_filled` reports gaps that the source has filled since.

  The last `skip_recent_days` days are left out: the newest UTC day of prices ends with an hour of
  the next delivery day, which is published in the afternoon. A run with `start_day` and `end_day`
  only checks those days.
#}
{% test complete_quarters(model, bronze, dataset, skip_recent_days=1) %}
with days as (
    select unnest(generate_series(
        min(ts_utc)::date,
        max(ts_utc)::date - {{ skip_recent_days }},
        interval 1 day
    ))::date as day
    from {{ bronze }}
),

zones as (
    select distinct zone from {{ ref("weather_points") }}
),

gaps as (
    select
        zones.zone,
        gaps.first_ts_utc,
        gaps.end_ts_utc
    from {{ ref("source_gaps") }} as gaps
    inner join zones on gaps.zone in ('*', zones.zone)
    where gaps.dataset = '{{ dataset }}'
),

gap_quarters as (
    select
        zone,
        ts_utc::date as day,
        count(*) as quarters
    from (
        select
            zone,
            unnest(generate_series(first_ts_utc, end_ts_utc - interval 15 minute, interval 15 minute))
                as ts_utc
        from gaps
    )
    group by all
),

present as (
    select
        zone,
        ts_utc::date as day,
        count(distinct ts_utc) as quarters
    from {{ model }} as model
    where not exists (
        select 1
        from gaps
        where
            gaps.zone = model.zone
            and model.ts_utc >= gaps.first_ts_utc
            and model.ts_utc < gaps.end_ts_utc
    )
    group by all
)

select
    zones.zone,
    days.day,
    coalesce(present.quarters, 0) as quarters_outside_gaps,
    96 - coalesce(gap_quarters.quarters, 0) as expected
from zones
cross join days
left join present using (zone, day)
left join gap_quarters using (zone, day)
where
    coalesce(present.quarters, 0) <> 96 - coalesce(gap_quarters.quarters, 0)
    {% if var("start_day") is not none -%}
    and days.day between date '{{ var("start_day") }}' and date '{{ var("end_day") }}'
    {%- endif %}
{% endtest %}
