{{ config(unique_key=["zone", "ts_utc"]) }}

-- Bronze keeps the quarter-hours that ENTSO-E sends, also for the hourly market before October
-- 2025 (ADR 0004); the market's own resolution is added here.
select
    zone,
    ts_utc,
    price as price_eur_mwh,
    case
        when ts_utc < timestamptz '{{ var("quarter_hour_prices_from") }}' then 60 else 15
    end as market_resolution_minutes,
    is_filled
from {{ source("bronze", "day_ahead_prices") }}
where {{ rows_in_window("ts_utc") }}
