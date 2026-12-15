-- A value of zone_hourly exists exactly when its four quarter-hours do.
select zone, ts_utc
from {{ ref("zone_hourly") }}
where
    (price_quarters_present = 4) <> (price_eur_mwh is not null)
    or (load_quarters_present = 4) <> (load_mw is not null)
    or (generation_quarters_present = 4) <> (generation_mw is not null)
