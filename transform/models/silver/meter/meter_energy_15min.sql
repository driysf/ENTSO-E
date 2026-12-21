{{ config(
    lookback_days=var("meter_lookback_days"),
    events_kept_days=var("meter_events_kept_days"),
    unique_key=["zone", "device_type", "ts_utc"],
) }}

-- Energy of the simulated meters and inverters per zone and quarter-hour (UTC), so that gold can
-- set them beside ENTSO-E's zones (ADR 0013). A reading's energy counts in the quarter-hour of the
-- reading; what a 10-second interval spans across a boundary is not split.
select
    zone,
    device_type,
    time_bucket(interval 15 minute, event_time_utc) as ts_utc,
    count(distinct device_id) as devices,
    count(*) as readings,
    -- Sums of bigints are 128-bit in DuckDB, which Iceberg would store as decimals.
    sum(delta_import_wh)::bigint as import_wh,
    sum(delta_export_wh)::bigint as export_wh,
    (sum(delta_import_wh) - sum(delta_export_wh))::bigint as net_wh,
    sum(delta_generated_wh)::bigint as generation_wh,
    count(*) filter (where counter_reset) as counter_resets,
    count(*) filter (where correction_method != 'none') as corrected_readings,
    count(*) filter (where source = 'quarantine') as quarantined_readings,
    count(distinct device_id) filter (where unknown_device) as unknown_devices
from {{ ref("meter_readings") }}
where {{ rows_in_window("event_time_utc") }}
group by all
