-- A weighted mean of prices lies between the lowest and the highest of them.
with bounds as (
    select
        date_trunc('hour', ts_utc) as ts_utc,
        min(price_eur_mwh) as lowest,
        max(price_eur_mwh) as highest
    from {{ ref("day_ahead_prices_15min") }}
    group by all
)

select national.ts_utc, national.national_price_proxy_eur_mwh, bounds.lowest, bounds.highest
from {{ ref("national_hourly") }} as national
inner join bounds on national.ts_utc = bounds.ts_utc
where national.national_price_proxy_eur_mwh not between bounds.lowest - 1e-9 and bounds.highest + 1e-9
