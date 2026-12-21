{#
  Which hours a run computes, as SQL timestamps. `none` means no limit on that side.

  1. `start_day` and `end_day` (UTC, both included): exactly those days. Dagster sets them.
  2. First run, `full_rebuild: true` or --full-refresh: everything.
  3. Otherwise: the last `lookback_days` days.

  A model with its own `lookback_days` config (the meter models) is too large for "everything": a
  first run or a rebuild covers its lookback, and older days are built by naming them.

  `extend_window_days` widens the window by that many days on each side, for a model that others
  read beyond their own window (meter_clock_daily).

  A model with an `events_kept_days` config reads events that the nightly maintenance deletes
  after that many days (ADR 0013). Its window never starts earlier than the second-oldest kept
  day, whose readings still have their previous reading: rebuilding a day whose events are gone
  would empty it.
#}
{% macro run_window() %}
{%- set first, last = var("start_day"), var("end_day") -%}
{%- set own_lookback = config.get("lookback_days") -%}
{%- set lookback = (own_lookback if own_lookback is not none else var("lookback_days")) | int -%}
{%- set everything = not is_incremental() or var("full_rebuild") or flags.FULL_REFRESH -%}
{%- if (first is none) != (last is none) -%}
    {{ exceptions.raise_compiler_error("Set both start_day and end_day, or neither") }}
{%- elif everything and own_lookback is none and first is none -%}
    {{ return({"start": none, "end": none}) }}
{%- else -%}
    {%- set extend = config.get("extend_window_days", 0) | int -%}
    {%- if first is not none -%}
        {%- set start = "timestamptz '" ~ first ~ " 00:00:00+00' - interval " ~ extend ~ " day" -%}
        {%- set end = "timestamptz '" ~ last ~ " 00:00:00+00' + interval " ~ (1 + extend) ~ " day" -%}
    {%- else -%}
        {%- set start = "current_date - interval " ~ (lookback + extend) ~ " day" -%}
        {%- set end = none -%}
    {%- endif -%}
    {%- set kept = config.get("events_kept_days") -%}
    {%- if kept is not none -%}
        {%- set start = "greatest(" ~ start ~ ", current_date - interval " ~ ((kept | int) - 1) ~ " day)" -%}
    {%- endif -%}
    {{ return({"start": start, "end": end}) }}
{%- endif -%}
{% endmacro %}


{# The bronze readings that a run needs: one more than it has hours, to close the last one. #}
{% macro readings_in_window(column) -%}
{%- set window = run_window() -%}
true
{%- if window.start is not none %} and {{ column }} >= {{ window.start }}{% endif %}
{%- if window.end is not none %} and {{ column }} <= {{ window.end }}{% endif %}
{%- endmacro %}


{#
  Pre-hook: empties the window that the model is about to fill, so that hours which are no longer
  in bronze disappear too. It shares the insert's transaction, so readers never see the gap.
#}
{% macro delete_window() %}
{%- if is_incremental() -%}
{%- set column = config.get("window_column", "ts_utc") -%}
{%- set window = month_window() if config.get("window_grain") == "month" else run_window() -%}
delete from {{ this }}
where true
{%- if window.start is not none %} and {{ column }} >= {{ window.start }}{% endif %}
{%- if window.end is not none %} and {{ column }} < {{ window.end }}{% endif %}
{%- endif -%}
{% endmacro %}


{#
  The run's window widened to whole UTC months, for a model of monthly rows: a changed day
  changes its month. Models set `window_grain: month` and the `window_column` that holds the month.
#}
{% macro month_window() %}
{%- set window = run_window() -%}
{{ return({
    "start": none if window.start is none else "date_trunc('month', " ~ window.start ~ ")",
    "end": none if window.end is none
        else "date_trunc('month', " ~ window.end ~ " - interval 1 microsecond) + interval 1 month",
}) }}
{% endmacro %}


{# The rows that a run of a monthly model needs: those of the whole months in its window. #}
{% macro rows_in_months(column) -%}
{%- set window = month_window() -%}
true
{%- if window.start is not none %} and {{ column }} >= {{ window.start }}{% endif %}
{%- if window.end is not none %} and {{ column }} < {{ window.end }}{% endif %}
{%- endmacro %}


{#
  The rows of a 15-minute or hourly table that a run needs: those of its hours. `history_days`
  reaches further back, for a model that compares each row with the days before it.
#}
{% macro rows_in_window(column, history_days=0) -%}
{%- set window = run_window() -%}
true
{%- if window.start is not none %} and {{ column }} >= {{ window.start }}{% if history_days %} - interval {{ history_days }} day{% endif %}{% endif %}
{%- if window.end is not none %} and {{ column }} < {{ window.end }}{% endif %}
{%- endmacro %}
