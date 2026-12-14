select zone
from {{ ref("weather_points") }}
group by zone
having sum(wind_weight) <= 0 or sum(solar_weight) <= 0
