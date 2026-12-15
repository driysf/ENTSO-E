{# The price lies within the market's harmonised limits on its delivery day (reference/price_limits.csv). #}
{% test within_price_limits(model, column_name) %}
select
    model.ts_utc,
    model.{{ column_name }},
    limits.min_eur_mwh,
    limits.max_eur_mwh
from {{ model }} as model
asof left join {{ ref("price_limits") }} as limits
    on model.ts_utc >= limits.valid_from_utc
where (model.{{ column_name }} between limits.min_eur_mwh and limits.max_eur_mwh) is not true
{% endtest %}
