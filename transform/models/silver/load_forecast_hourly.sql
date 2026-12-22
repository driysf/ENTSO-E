{{ config(unique_key=["zone", "ts_utc"]) }}

-- The TSO's day-ahead load forecast, per zone and UTC hour: the mean of its quarter-hours (or its
-- one hourly value). An hour the forecast does not cover in full is left out. arrived_at is when
-- the forecast reached the lakehouse, which the price forecast treats as its publication (ADR 0016).
select
    zone,
    date_trunc('hour', ts_utc) as ts_utc,
    avg(load_forecast_mw) as load_forecast_mw,
    max(ingested_at) as arrived_at
from {{ source("bronze", "load_forecast") }}
where {{ rows_in_window("ts_utc") }}
group by all
having sum(resolution_minutes) = 60
