{# Seconds that Rome is ahead of UTC at a moment: 3600 in winter, 7200 in summer. #}
{% macro rome_offset_s(moment) -%}
(epoch(timezone('Europe/Rome', {{ moment }})) - epoch({{ moment }}))
{%- endmacro %}


{#
  How far ahead the clock of a device that sends Rome's time as UTC is, for one event: the offset
  `k` (1 or 2 hours) for which the event, moved back by `k`, falls at a time when Rome is `k`
  ahead. In the hour that repeats each autumn both fit; then the later one, unless it would be
  after the arrival. A time that Rome skips in spring fits neither: then the day's median offset.
#}
{% macro local_time_offset_s(raw, arrived, fallback) -%}
case
    when {{ rome_offset_s(raw ~ " - interval 3600 second") }} = 3600
        and ({{ rome_offset_s(raw ~ " - interval 7200 second") }} != 7200
            or epoch({{ raw }}) - 3600 <= epoch({{ arrived }}) + {{ var("clock_tolerance_s") }})
        then 3600
    when {{ rome_offset_s(raw ~ " - interval 7200 second") }} = 7200 then 7200
    else {{ fallback }}
end
{%- endmacro %}


{#
  How far ahead a drifting clock is at a raw time. Each of the device's days gives a point: its
  median offset, at its median arrival as the device's clock showed it. A day whose clock was right
  counts as 0. Straight lines join the points and go on past the first and the last, so corrected
  times stay in order across midnight, where one offset per day would jump, and a steady drift is
  followed into hours that have no median yet. A device with a single day gets its median.
#}
{% macro interpolated_offset_s(raw_s, anchor, offset, prev_anchor, prev_offset, next_anchor, next_offset) -%}
case
    when {{ next_anchor }} is not null and ({{ raw_s }} >= {{ anchor }} or {{ prev_anchor }} is null)
        then {{ offset }} + ({{ raw_s }} - {{ anchor }}) * ({{ next_offset }} - {{ offset }}) / ({{ next_anchor }} - {{ anchor }})
    when {{ prev_anchor }} is not null
        then {{ prev_offset }} + ({{ raw_s }} - {{ prev_anchor }}) * ({{ offset }} - {{ prev_offset }}) / ({{ anchor }} - {{ prev_anchor }})
    else {{ offset }}
end
{%- endmacro %}


{# The first moment that a meter test looks at: the run's first day, or the meter lookback. #}
{% macro meter_test_start() -%}
{%- if var("start_day") is not none -%}
timestamptz '{{ var("start_day") }} 00:00:00+00'
{%- else -%}
current_date - interval {{ var("meter_lookback_days") | int }} day
{%- endif -%}
{%- endmacro %}
