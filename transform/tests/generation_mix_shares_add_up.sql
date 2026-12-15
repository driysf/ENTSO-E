-- Without storage, the shares of an hour with all its quarter-hours add up to 1.
select zone, ts_utc, sum(share_of_generation) as total
from {{ ref("generation_mix_hourly") }}
where generation_quarters_present = 4
group by all
having abs(sum(share_of_generation) - 1) > 1e-9
