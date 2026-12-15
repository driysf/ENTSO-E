{{ config(
    unique_key=["zone", "month", "renewable_share_from"],
    window_column="month",
    window_grain="month",
) }}

-- How prices move with the renewable share: hours per zone, and for Italy (IT), grouped by UTC
-- month and by tenths of the renewable share of generation. Italy leaves out hours with suspect
-- load, which weighs its price proxy.
with hours as (
    select
        zone,
        ts_utc,
        price_eur_mwh as price,
        renewable_share
    from {{ ref("zone_hourly") }}
    where {{ rows_in_months("ts_utc") }}

    union all

    select
        'IT' as zone,
        ts_utc,
        national_price_proxy_eur_mwh as price,
        renewable_share
    from {{ ref("national_hourly") }}
    where {{ rows_in_months("ts_utc") }} and not load_suspect
),

banded as (
    select
        zone,
        date_trunc('month', ts_utc)::date as month,
        least(floor(renewable_share * 10), 9)::integer as band,
        price
    from hours
    where price is not null and renewable_share is not null
)

select
    zone,
    month,
    (band / 10)::decimal(2, 1) as renewable_share_from,
    ((band + 1) / 10)::decimal(2, 1) as renewable_share_to,
    count(*) as hours,
    avg(price) as mean_price_eur_mwh,
    median(price) as median_price_eur_mwh,
    min(price) as min_price_eur_mwh,
    max(price) as max_price_eur_mwh
from banded
group by zone, month, band
