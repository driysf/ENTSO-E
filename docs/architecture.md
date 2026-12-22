# Architecture

This page describes what exists today. The target design is in [CLAUDE.md](../CLAUDE.md), and the reasons behind
each choice are in the [ADRs](adr/).

```mermaid
flowchart LR
    subgraph dagster [Dagster]
        web[webserver :3000] --> code[code server]
        daemon[daemon] --> code
    end
    code -- "1. load table" --> lk[Lakekeeper :8181]
    lk -- "2. AssumeRole" --> s3[(SeaweedFS :8333)]
    lk -- "3. temporary credentials" --> code
    code -- "4. read and write files" --> s3
    lk --> pg[(Postgres)]
    dagster --> pg
```

## Batch ingestion
```mermaid
flowchart LR
    entsoe[ENTSO-E API] --> client
    meteo[Open-Meteo API] --> client[clients]
    client -- "responses, unmodified" --> raw[(raw bucket)]
    raw --> parser[parsers] -- "typed rows" --> bronze[(Iceberg bronze)]
```

Each Dagster asset maintains one bronze table. For every zone and UTC day it stores the response, parses it, and
replaces that zone and day in Iceberg. With `rebuild_from_raw` it skips the API and starts from the stored responses.

| Bronze table | Source | Status |
|---|---|---|
| `weather_observed` | Open-Meteo, ERA5 | Loaded since 2025-01-01 |
| `weather_forecast` | Open-Meteo, previous runs | Loaded since 2025-01-01 |
| `day_ahead_prices`, `actual_load`, `generation_per_type` | ENTSO-E | Verified on real responses; quarter-hourly; not republishable (ADR 0004) |

Details: [ENTSO-E client](adr/0004-entsoe-client.md), [weather](adr/0005-open-meteo.md),
[bronze writes](adr/0006-bronze-writes.md).

## Transformations
dbt reads bronze and writes silver and gold. DuckDB does the computing, and the tables are Iceberg tables in the same
catalog. In Dagster, every dbt model is an asset with daily partitions, and every dbt test an asset check. When bronze
days change, the silver and gold days that depend on them are rebuilt. Small reference tables (production types,
price limits, known source gaps) are CSV files in `transform/reference`.

| Silver table | One row per |
|---|---|
| `weather_observed_hourly` | Zone and hour |
| `weather_forecast_hourly` | Zone, hour and lead time |
| `day_ahead_prices_15min`, `actual_load_15min` | Zone and quarter-hour |
| `generation_15min` | Zone, production type and quarter-hour |
| `meter_readings` | Meter or inverter event, with its corrected time and energy (kept 30 days) |
| `meter_clock_daily` | Device and day: how far its clock was off |
| `meter_energy_15min` | Zone, device type and quarter-hour: import, export, net and generation |

| Gold table | One row per |
|---|---|
| `zone_hourly` | Zone and hour: price, load, generation, renewable shares, residual load, weather |
| `generation_mix_hourly` | Zone, hour and fuel group |
| `national_hourly` | Hour, for Italy, with a load-weighted price proxy |
| `price_vs_renewable_share` | Zone or Italy, month and tenth of the renewable share |
| `price_forecast` | Zone and hour of a delivery day: the forecast, its model version and both baselines (Python, not dbt) |
| `price_forecast_evaluation` | The same, with the price that cleared (Python, not dbt) |

Details: [silver weather](adr/0007-silver-weather.md), [ENTSO-E silver and gold](adr/0011-entsoe-silver-gold.md),
[silver meter readings](adr/0013-silver-meter-readings.md).

## Price forecast
At 10:00 Rome time each day, Dagster forecasts tomorrow's price per zone and hour with the champion model of MLflow's
registry, from what the sources had published by then, and writes `gold.price_forecast`. When the day's prices arrive,
`gold.price_forecast_evaluation` puts them next to the forecast, and a check warns when the 14-day skill against last
week drops below 0. On the first of each month a retraining registers a new model version, which becomes the champion
only if it is no worse on the month just ended. A challenger model, which also sees the TSO's day-ahead load forecast
(`silver.load_forecast_hourly`, fetched every half hour until it is in), forecasts next to it in the same rows; after
28 live days from 7 January a check's comparison, with a Diebold-Mariano test, decides whether it replaces the
chosen model. Details: [spec](ml-spec.md),
[ADR 0015](adr/0015-day-ahead-price-forecast.md), [ADR 0016](adr/0016-load-forecast-challenger.md).

## Streaming
```mermaid
flowchart LR
    silver[(silver weather)] --> sim[meter simulator]
    sim -- "readings" --> kafka[Kafka: meter-readings]
    sim -- "device list" --> devices[(reference.devices)]
    kafka --> spark[Spark: bronze-stream]
    spark -- "valid, each once" --> readings[(bronze.meter_readings)]
    spark -- "impossible or old time" --> quarantine[(bronze.meter_readings_quarantine)]
    spark -- "breaks the contract" --> rejected[(bronze.meter_readings_rejected)]
    spark -- "breaks the contract" --> dlq[Kafka: meter-readings-dlq]
    readings --> dbt[dbt, every 6 hours]
    quarantine --> dbt
    devices --> dbt
    dbt --> meter[(silver.meter_*)]
```

The simulator produces readings of smart meters and PV inverters, including late, duplicated and broken ones. The
format is a [JSON Schema file](../quality/contracts/meter-reading.v1.schema.json). The stream writes bronze outside
Dagster, so a schedule builds the meter models from it, every 6 hours, while the stream runs.

Details: [Kafka and JSON events](adr/0008-kafka-and-json-events.md), [meter simulator](adr/0009-meter-simulator.md), [Spark streaming](adr/0010-spark-streaming.md).

## Maintenance
Dagster jobs keep the Iceberg tables fast: hourly compaction of the streaming tables, compaction of
`silver.meter_readings` after each meter build, and daily compaction, manifest merging and snapshot expiry for all
tables, after deleting meter events older than 30 days. Each starts Spark for the length of its run.
Details: [Spark streaming](adr/0010-spark-streaming.md#maintenance).

## Services

| Service | Role |
|---|---|
| `postgres` | Two databases: `dagster` (runs, schedules) and `catalog` (Lakekeeper) |
| `seaweedfs` | S3 storage (buckets `lakehouse` for Iceberg and `raw` for API responses) and the STS endpoint that issues temporary credentials |
| `lakekeeper-migrate` | One-shot: applies the catalog's database migrations |
| `lakekeeper` | Iceberg REST catalog |
| `lakekeeper-init` | One-shot: bootstraps the catalog and registers the `lakehouse` warehouse |
| `dagster-code` | Loads the project's code, and is where runs execute, Spark for maintenance included |
| `dagster-webserver`, `dagster-daemon` | UI, and schedules, sensors and backfills |
| `dbt` | Runs dbt inside the stack's network, only started by `make dbt-build`. Dagster runs dbt in its own containers |
| `smoke` | Integration test, only started by `make smoke` and `make stream-smoke` |
| `kafka` | Event broker, one node in KRaft mode. Started by `make stream` |
| `kafka-topics` | One-shot: creates the topics |
| `simulator` | Smart meters and PV inverters, with a control API on 127.0.0.1:8090. Started by `make stream` |
| `dashboard` | Streamlit on 127.0.0.1:8501, reading gold and the meter aggregates. Started by `make dashboard` |
| `bronze-stream` | Spark job from Kafka to Iceberg bronze. Started by `make stream` |
| `replay` | Simulates a past period and stores it with Spark, then stops. Started by `make replay` |
