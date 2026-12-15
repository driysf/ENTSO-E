# Reference tables

Small tables that the models read, kept as CSV so that a change is a reviewed commit (ADR 0011). They are read
by the ephemeral models in `models/reference`, not loaded as dbt seeds: a seed is a table, and dbt cannot rebuild
tables on our Iceberg catalog (ADR 0007).

| File | What |
|---|---|
| `production_types.csv` | ENTSO-E production types: fuel group, renewable fraction, wind or solar, storage |
| `price_limits.csv` | The day-ahead market's harmonised minimum and maximum prices, from when they apply |
| `source_gaps.csv` | Data the source never published, so that the completeness tests can stay exact elsewhere |
