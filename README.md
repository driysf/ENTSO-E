# eurogrid-lakehouse

[![CI](https://github.com/driysf/ENTSO-E/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/driysf/ENTSO-E/actions/workflows/ci.yml)

An open-source data platform for European electricity-market data, starting with the Italian bidding zones.

**Status:** Phase 1 in progress. Weather data flows from the API to silver Iceberg tables, with one row per zone and
hour. The ENTSO-E client and assets are written but **unverified**: they have only been tested on hand-written XML.

## How to run
You need Linux (on Windows, WSL2 with Ubuntu), Docker with Compose, `make` and
[uv](https://docs.astral.sh/uv/getting-started/installation/).

On WSL2, enable your distribution in Docker Desktop (Settings > Resources > WSL integration) and clone into the
Linux filesystem (`~/`), because `/mnt/c` and `/mnt/d` are much slower.

```bash
make setup   # install the Python workspace and the git hooks
make .env    # create .env from .env.example
make up      # build and start the stack
make smoke   # write a table with PyIceberg, read it back with DuckDB
```

| What | Where |
|---|---|
| Dagster | http://localhost:3000 |
| Lakekeeper | http://localhost:8181 |
| S3 endpoint | http://localhost:8333 |

`make down` stops the stack and keeps the data; `make clean` deletes it. Run `make` to list every command.

To use your own passwords, edit `.env` before the first `make up`: they are stored in the data volumes, so
changing them later requires `make clean`. After pulling changes, compare your `.env` with `.env.example` for new
variables.

## Load data
In the [Dagster UI](http://localhost:3000), open an asset in the `entsoe` or `open_meteo` group, choose **Materialize**, and select a
range of days. Weather needs no account. The ENTSO-E assets need a token in `.env` as `ENTSOE_API_TOKEN`, followed
by `make up`.

Loading the same days again replaces them, so it is always safe. Weather is also loaded every morning
by a schedule. The ENTSO-E schedules are off; switch them on under **Automation**.

Silver follows by itself: within a minute after bronze days change, Dagster rebuilds and tests exactly those days.

To run dbt by hand, for example after changing a model:

```bash
make dbt-build                                     # the last 14 days
make dbt-build ARGS="--vars 'full_rebuild: true'"  # everything
```

## Documentation
- [Architecture](docs/architecture.md)
- Decisions: [uv workspace](docs/adr/0001-uv-workspace.md), [SeaweedFS](docs/adr/0002-local-object-store.md),
  [Lakekeeper and vended credentials](docs/adr/0003-iceberg-catalog.md),
  [ENTSO-E client](docs/adr/0004-entsoe-client.md), [weather data](docs/adr/0005-open-meteo.md),
  [bronze writes](docs/adr/0006-bronze-writes.md), [silver weather](docs/adr/0007-silver-weather.md),
  [Kafka and JSON events](docs/adr/0008-kafka-and-json-events.md)

## Data sources
- Electricity: [ENTSO-E Transparency Platform](https://transparency.entsoe.eu/)
- Weather: [Open-Meteo.com](https://open-meteo.com/) ([CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)),
  free for non-commercial use
- Location of the weather points: [OpenStreetMap contributors](https://www.openstreetmap.org/copyright) (ODbL) and
  the [WRI Global Power Plant Database](https://github.com/wri/global-power-plant-database) (CC BY 4.0)
