{# True when the whole history is computed: first run, `full_rebuild: true` or --full-refresh. #}
{% macro is_rebuild() %}
{{ return(not is_incremental() or var("full_rebuild") or flags.FULL_REFRESH) }}
{% endmacro %}


{# The first hour that a normal run computes again. #}
{% macro window_start() -%}
current_date - interval {{ var("lookback_days") | int }} day
{%- endmacro %}


{#
  Pre-hook. delete+insert only deletes the keys it is about to insert, so a rebuild empties the
  table first. It runs in the same transaction as the insert, so readers never see it empty.
#}
{% macro empty_before_rebuild() %}
{% if is_incremental() and is_rebuild() %}delete from {{ this }}{% endif %}
{% endmacro %}
