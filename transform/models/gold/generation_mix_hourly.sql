{{ config(unique_key=["zone", "ts_utc", "fuel_group"]) }}

-- Generation per zone, UTC hour and fuel group (reference/production_types.csv). Shares are of the
-- generation without storage, as in zone_hourly, so they add up to 1 without the storage row.
with quarters as (
    select
        generation.zone,
        generation.ts_utc,
        types.fuel_group,
        bool_and(types.is_storage) as is_storage,
        sum(generation.generation_mw) as generation_mw,
        sum(generation.consumption_mw) as consumption_mw
    from {{ ref("generation_15min") }} as generation
    inner join {{ ref("production_types") }} as types on generation.production_type = types.code
    where {{ rows_in_window("generation.ts_utc") }}
    group by all
),

present as (
    select
        zone,
        date_trunc('hour', ts_utc) as ts_utc,
        count(distinct ts_utc) as quarters
    from quarters
    group by all
),

-- A group without a row in a quarter-hour generated nothing in it, hence the sum over four.
hourly as (
    select
        zone,
        date_trunc('hour', ts_utc) as ts_utc,
        fuel_group,
        bool_and(is_storage) as is_storage,
        sum(generation_mw) / 4 as generation_mw,
        sum(consumption_mw) / 4 as consumption_mw
    from quarters
    group by all
)

select
    hourly.zone,
    hourly.ts_utc,
    timezone('Europe/Rome', hourly.ts_utc) as ts_local,
    hourly.fuel_group,
    hourly.is_storage,
    present.quarters as generation_quarters_present,
    case when present.quarters = 4 then hourly.generation_mw end as generation_mw,
    case when present.quarters = 4 then hourly.consumption_mw end as consumption_mw,
    case
        when present.quarters = 4 and not hourly.is_storage
            then hourly.generation_mw / nullif(
                sum(hourly.generation_mw) filter (where not hourly.is_storage)
                    over (partition by hourly.zone, hourly.ts_utc),
                0
            )
    end as share_of_generation
from hourly
inner join present using (zone, ts_utc)
