select *
from
    read_csv(
        '{{ var("reference_dir") }}/source_gaps.csv',
        header = true,
        columns = {
            'dataset': 'varchar',
            'zone': 'varchar',
            'first_ts_utc': 'timestamptz',
            'end_ts_utc': 'timestamptz',
            'reason': 'varchar',
            'confirmed_on': 'date'
        }
    )
