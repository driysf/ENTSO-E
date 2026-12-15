{{ config(severity="warn") }}

-- Not an error: lists the days with suspect load, which gold marks so analyses can leave them out.
select
    zone,
    ts_utc::date as day,
    count(*) as suspect_quarters
from {{ ref("actual_load_15min") }}
where load_suspect
group by all
