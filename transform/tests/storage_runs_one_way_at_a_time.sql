-- ENTSO-E reports storage as either generating or consuming in a quarter-hour, never both.
select generation.*
from {{ ref("generation_15min") }} as generation
inner join {{ ref("production_types") }} as types on generation.production_type = types.code
where types.is_storage and generation.generation_mw > 0 and generation.consumption_mw > 0
