# 0007: Silver weather: one row per zone and hour

- Status: accepted
- Date: 2026-12-14

## Context
Bronze holds weather at three points per zone (ADR 0005). Prices, load and generation come per zone, so silver must
combine the points. The models will explain wind and solar output, so the combination should follow the plants.

## How points are combined
`weather_observed_hourly` has one row per zone and UTC hour. `weather_forecast_hourly` has one per zone, hour and
`lead_days`.

| Column | Points used |
|---|---|
| `wind_speed_10m_ms`, `wind_speed_100m_ms` | Mean of the wind points |
| `wind_speed_100m_cubed_m3s3` | Mean of the cubed speeds at the wind points |
| `shortwave_radiation_wm2`, `cloud_cover_pct` | Mean of the solar points |
| `temperature_c` | Mean of all three points |

**By technology, not over all points.** In South and Centre-South, the windiest of the three points is the one
with only solar plants, so a plain mean would describe wind that hardly any turbine sees.

**Equal weights within a technology.** The plant data says where plants cluster, not how much they produce (ADR
0005), so finer weights would be false precision. They are columns of `weather_points.csv`, next to the coordinates,
and can be changed there.

**The cubed speed is averaged separately**, because wind power grows with the cube of the speed and the cube of a
mean is not the mean of the cubes. In the data since January 2025, cubing the mean of the three points loses between
12% (Sardinia) and 31% (Calabria).

**All points or no row.** If a point is missing, the mean would not be comparable with the other hours.

## What an hour means
`ts_utc` is the **start** of the hour a row describes, as in ENTSO-E. Open-Meteo is different: radiation is the mean
of the hour *before* its timestamp, and the other variables are values at that instant. So, for the hour from 10:00
to 11:00:

- radiation is the reading stamped 11:00
- every other variable is the mean of the readings at 10:00 and 11:00

Joining without this shift would make the sun one hour late. An hour therefore needs the next reading, and the last
day loaded ends at 22:00 until the following day arrives.

This does not weaken the leakage rule of ADR 0005. The latest reading used for day D is midnight at its end, and
lead 2 predicted that 48 hours earlier, 12 hours before the auction closes.

## How the tables are built
**Incremental, `delete+insert`.** A run computes the last 14 days again (`lookback_days`), which covers the 10 days
that the daily schedules fetch again. After a backfill of older days, rebuild everything:

```bash
make dbt-build ARGS="--vars 'full_rebuild: true'"
```

A rebuild empties the table and fills it in the same transaction, so readers never see it empty. `--full-refresh`
does the same. The tables are small (about 120,000 and 240,000 rows), so they are not partitioned.

**Dagster builds a table when its bronze table has changed**, through `dagster-dbt`. It waits until no run or backfill
is writing to the bronze table. This is on by default, unlike the schedules, because it calls no outside service.
Missing bronze days do not block a build: ERA5 is late, so the newest days are always missing. A failed data test
fails the run, but the new rows are already in the table by then.

**dbt cannot rebuild tables the usual way here.** For a `table` model or a full refresh, dbt creates a new table and
renames it. DuckDB cannot do that on an Iceberg REST catalog. What we tried on 2026-12-14, with duckdb 2.0.1:

| Attempt | Error |
|---|---|
| `table` model, dbt-duckdb 1.11.1 | `cannot commit this transaction atomically because it mixes table updates with rename/drop requests` |
| `table` model, dbt-duckdb 1.12.0 with `supports_rename: false` | `Cannot create table deleted within a transaction` |
| Own materialization with `create or replace table` | `CREATE OR REPLACE not supported in DuckDB-Iceberg` |

Upstream issues, both open:
- [duckdb-iceberg #784](https://github.com/duckdb/duckdb-iceberg/issues/784): support `CREATE OR REPLACE TABLE`. An
  [implementation](https://github.com/duckdb/duckdb-iceberg/pull/1786) was merged on 2026-12-01 but is not in the
  extension we use.
- [dbt-duckdb #951](https://github.com/duckdb/dbt-duckdb/issues/951): describe per catalog what dbt may do.

Because the behaviour depends on both versions, they are **pinned**: `dbt-duckdb==1.11.1` and `duckdb==2.0.1`. The
DuckDB extensions are downloaded when the image is built. Once a release supports `CREATE OR REPLACE`, normal `table`
models become possible, and the pins and the pre-hook can go.

**Changing the columns of a table** makes the next run fail on purpose (`on_schema_change: fail`). Drop the table
and run again. Nothing is lost, because silver can always be computed from bronze.

## Tests
- dbt unit tests cover the weighting, the hour shift, gaps and missing points.
- Data tests check unique keys, nulls, plausible ranges, and **completeness**: 24 rows per zone and UTC day, from
  the first to the last day in bronze. The last 2 days are left out. Gaps fail, including missing days and zones.
  So do older days that were loaded after the first run, until you rebuild.
- The completeness test looks for holes, not for old data: if ingestion stops, it keeps passing. Alerts on stale data
  are part of Phase 2.

## Known gaps
- **The cube overstates wind power above rated speed.** A turbine stops gaining at about 12 m/s and shuts down in
  storms, but the cube keeps growing. Capping the speed at 12 m/s would lower the total by 3% overall and 7% in
  Sardinia. Planned as a gold/ML feature: turn each point's speed into a capacity factor with a generic power curve,
  *then* average the points.
- **Files pile up.** Each run adds files and marks old rows as deleted, without rewriting the old files. This is
  harmless at our size. Dropping and rebuilding a table cleans it up; proper compaction can come later.
