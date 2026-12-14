{{ config(materialized="ephemeral") }}

select
    zone,
    latitude,
    longitude,
    wind_weight,
    solar_weight
from
    read_csv(
        '{{ var("weather_points_csv") }}',
        header = true,
        columns = {
            'zone': 'varchar',
            'latitude': 'double',
            'longitude': 'double',
            'wind_weight': 'double',
            'solar_weight': 'double',
            'description': 'varchar'
        }
    )
