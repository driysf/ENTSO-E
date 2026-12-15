{{ config(unique_key=["ts_utc"]) }}

-- Italy per UTC hour: the sum of its zones, which exists only when every zone has the value.
{%- set summed = [
    "load_mw", "generation_mw", "renewable_mw", "wind_mw", "solar_mw",
    "storage_generation_mw", "storage_consumption_mw",
] %}

with zones as (
    select *
    from {{ ref("zone_hourly") }}
    where {{ rows_in_window("ts_utc") }}
),

-- The national price proxy: zonal prices weighted by each zone's load. Not the PUN Index GME, which
-- GME weights by the purchases on its market (ADR 0011). Weighted per quarter-hour, because the
-- four prices and loads of an hour may differ, then averaged over the hour.
proxy_quarters as (
    select
        prices.ts_utc,
        count(*) as zones,
        sum(prices.price_eur_mwh * load.load_mw) / nullif(sum(load.load_mw), 0) as price
    from {{ ref("day_ahead_prices_15min") }} as prices
    inner join {{ ref("actual_load_15min") }} as load
        on prices.zone = load.zone and prices.ts_utc = load.ts_utc
    where {{ rows_in_window("prices.ts_utc") }}
    group by prices.ts_utc
),

proxy as (
    select
        date_trunc('hour', ts_utc) as ts_utc,
        count(*) as quarters,
        avg(price) as price
    from proxy_quarters
    where zones = {{ var("zone_count") }}
    group by all
),

national as (
    select
        ts_utc,
        count(*) as zones_present,
        {%- for column in summed %}
        case when count({{ column }}) = {{ var("zone_count") }} then sum({{ column }}) end as {{ column }},
        {%- endfor %}
        bool_or(load_suspect) as load_suspect
    from zones
    group by ts_utc
)

select
    national.ts_utc,
    timezone('Europe/Rome', national.ts_utc) as ts_local,
    timezone('Europe/Rome', national.ts_utc)::date as local_date,
    national.zones_present,
    case when proxy.quarters = 4 then proxy.price end as national_price_proxy_eur_mwh,
    {%- for column in summed %}
    national.{{ column }},
    {%- endfor %}
    national.load_suspect,
    national.renewable_mw / nullif(national.generation_mw, 0) as renewable_share,
    national.renewable_mw / nullif(national.load_mw, 0) as renewable_share_of_load,
    national.load_mw - national.wind_mw - national.solar_mw as residual_load_mw
from national
left join proxy on national.ts_utc = proxy.ts_utc
