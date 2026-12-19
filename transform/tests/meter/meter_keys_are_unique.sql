-- Each event once, each device-day once, each zone, device type and quarter-hour once.
select 'meter_readings' as model, event_id as key, count(*) as copies
from {{ ref("meter_readings") }}
where event_time_utc >= {{ meter_test_start() }}
group by event_id
having count(*) > 1
union all
select 'meter_clock_daily', device_id || ' ' || day, count(*)
from {{ ref("meter_clock_daily") }}
where day >= {{ meter_test_start() }}
group by device_id, day
having count(*) > 1
union all
select 'meter_energy_15min', zone || ' ' || device_type || ' ' || ts_utc, count(*)
from {{ ref("meter_energy_15min") }}
where ts_utc >= {{ meter_test_start() }}
group by zone, device_type, ts_utc
having count(*) > 1
