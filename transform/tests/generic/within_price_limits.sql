{# The price lies within the market's harmonised limits on its delivery day (reference/price_limits.csv). #}
{% test within_price_limits(model, column_name) %}
with prices as (
    select ts_utc, {{ column_name }} as price
    from {{ model }}
)

select
    prices.ts_utc,
    prices.price,
    limits.min_eur_mwh,
    limits.max_eur_mwh
from prices
asof left join {{ ref("price_limits") }} as limits
    on prices.ts_utc >= limits.valid_from_utc
where (prices.price between limits.min_eur_mwh and limits.max_eur_mwh) is not true
{% endtest %}
