select *
from
    read_csv(
        '{{ var("reference_dir") }}/production_types.csv',
        header = true,
        columns = {
            'code': 'varchar',
            'name': 'varchar',
            'fuel_group': 'varchar',
            'renewable_fraction': 'double',
            'is_wind_or_solar': 'boolean',
            'is_storage': 'boolean'
        }
    )
