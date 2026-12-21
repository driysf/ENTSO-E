{{ config(
    lookback_days=var("meter_lookback_days"),
    events_kept_days=var("meter_events_kept_days"),
    unique_key=["day", "reason"],
    window_column="day",
) }}

-- Meter events that broke the contract, per UTC day of arrival and rule, so that their share
-- outlives the 30 days that bronze keeps events (ADR 0013). The dashboard reads it (ADR 0014).
select
    arrived_at::date as day,
    reason,
    count(*) as events
from {{ source("bronze", "meter_readings_rejected") }}
where {{ rows_in_window("arrived_at") }}
group by all
