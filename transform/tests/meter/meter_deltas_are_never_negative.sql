-- A register that goes down is a reset, whose delta is the new value: never below zero.
select event_id, delta_import_wh, delta_export_wh, delta_generated_wh
from {{ ref("meter_readings") }}
where event_time_utc >= {{ meter_test_start() }}
    and (delta_import_wh < 0 or delta_export_wh < 0 or delta_generated_wh < 0)
