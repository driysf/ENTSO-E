{#
  Which hours a run computes, as SQL timestamps. `none` means no limit on that side.

  1. `start_day` and `end_day` (UTC, both included): exactly those days. Dagster sets them.
  2. First run, `full_rebuild: true` or --full-refresh: everything.
  3. Otherwise: the last `lookback_days` days.
#}
{% macro run_window() %}
{%- set first, last = var("start_day"), var("end_day") -%}
{%- if (first is none) != (last is none) -%}
    {{ exceptions.raise_compiler_error("Set both start_day and end_day, or neither") }}
{%- elif first is not none -%}
    {{ return({
        "start": "timestamptz '" ~ first ~ " 00:00:00+00'",
        "end": "timestamptz '" ~ last ~ " 00:00:00+00' + interval 1 day",
    }) }}
{%- elif not is_incremental() or var("full_rebuild") or flags.FULL_REFRESH -%}
    {{ return({"start": none, "end": none}) }}
{%- else -%}
    {{ return({"start": "current_date - interval " ~ var("lookback_days") | int ~ " day", "end": none}) }}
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
{%- set window = run_window() -%}
delete from {{ this }}
where true
{%- if window.start is not none %} and ts_utc >= {{ window.start }}{% endif %}
{%- if window.end is not none %} and ts_utc < {{ window.end }}{% endif %}
{%- endif -%}
{% endmacro %}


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
