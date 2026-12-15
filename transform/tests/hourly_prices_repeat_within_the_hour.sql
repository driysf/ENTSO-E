-- Before the switch to 15-minute prices, the four quarter-hours of an hour have one price.
select
    zone,
    date_trunc('hour', ts_utc) as hour_utc,
    count(distinct price_eur_mwh) as prices
from {{ ref("day_ahead_prices_15min") }}
where market_resolution_minutes = 60
group by all
having count(distinct price_eur_mwh) > 1
