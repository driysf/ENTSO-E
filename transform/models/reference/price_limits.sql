select *
from
    read_csv(
        '{{ var("reference_dir") }}/price_limits.csv',
        header = true,
        columns = {
            'valid_from_utc': 'timestamptz',
            'min_eur_mwh': 'double',
            'max_eur_mwh': 'double',
            'source': 'varchar'
        }
    )
