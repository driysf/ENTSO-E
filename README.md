# eurogrid-lakehouse

[![CI](https://github.com/driysf/ENTSO-E/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/driysf/ENTSO-E/actions/workflows/ci.yml)

An open-source data platform for European electricity-market data, starting with the Italian bidding zones.

**Status:** Phase 1 done, Phase 2 in progress. ENTSO-E prices, load and generation and Open-Meteo weather flow from
the APIs through bronze and silver to hourly gold tables per zone and for Italy, since 2025-01-01. Readings of
simulated smart meters flow through Kafka and Spark into bronze, and from there into silver.

```mermaid
flowchart LR
    entsoe[ENTSO-E API] --> dagster[Dagster assets]
    meteo[Open-Meteo API] --> dagster
    dagster --> bronze[(Iceberg bronze)]
    sim[meter simulator] --> kafka[Kafka] --> spark[Spark Structured Streaming] --> bronze
    bronze --> dbt[dbt + DuckDB] --> silver[(silver: 15 min, hourly weather, meter readings)] --> gold[(gold: hourly per zone and Italy)]
```

Iceberg tables live in SeaweedFS (S3) behind the Lakekeeper catalog; [architecture](docs/architecture.md) has the
details.

## How to run
You need Linux (on Windows, WSL2 with Ubuntu), Docker with Compose, `make` and
[uv](https://docs.astral.sh/uv/getting-started/installation/).

| | Batch only (`make up`) | With streaming (`make stream`) |
|---|---|---|
| Memory for Docker | 4 GB | 10 GB with the dashboard, 11 GB to replay while streaming |
| CPU cores | 2 | 4 |
| Free disk | 10 GB | 15 GB, 45 GB after a month |

Measured: the batch stack uses about 1.4 GB, and Spark adds 1.5 GB for a minute while Dagster compacts tables. With
streaming, the other containers peak at 4.75 GB during compaction and the Spark job at about 2.8 GB in the worst case
(it is capped at 3.5 GB): about 7.6 GB together. The dashboard adds up to 0.4 GB (it is capped at 768 MB), and 10 GB
leaves room for Docker and WSL themselves. A replay adds up to 2.8 GB more
([ADR 0010](docs/adr/0010-spark-streaming.md)).
The images take about 7 GB; Kafka keeps up to 2 GB. Meter events are kept for 30 days, about 0.66 GB a day in bronze
and silver, plus up to 10 GB of files that the meter models replaced and that go the next night
([ADR 0013](docs/adr/0013-silver-meter-readings.md)).

On Windows, Docker Desktop's WSL2 backend gets half of the computer's memory by default. To change it, edit
`%UserProfile%\.wslconfig`, then run `wsl --shutdown` and restart Docker Desktop:

```ini
[wsl2]
memory=10GB   # streaming and the dashboard; 11GB to replay while streaming
```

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

**Optional: table previews in Lakekeeper.** They run in your browser, which must find the storage under the name that the
containers use. Add this line to your hosts file (`/etc/hosts`, or `C:\Windows\System32\drivers\etc\hosts` if your
browser runs on Windows):

```
127.0.0.1 seaweedfs
```

`make down` stops the stack and keeps the data; `make clean` deletes it. Run `make` to list every command.

To use your own passwords, edit `.env` before the first `make up`: they are stored in the data volumes, so
changing them later requires `make clean`. After pulling changes, compare your `.env` with `.env.example` for new
variables.

## Load data
In the [Dagster UI](http://localhost:3000), open an asset in the `entsoe` or `open_meteo` group, choose **Materialize**, and select a
range of days. Weather needs no account. The ENTSO-E assets need a token in `.env` as `ENTSOE_API_TOKEN`, followed
by `make up` (ask for one by email to the ENTSO-E Transparency Platform, after registering there).

Loading the same days again replaces them, so it is always safe. Schedules load every dataset again each day, for
the last week or so, because the sources revise their data; once a week, the ENTSO-E datasets reload the last 60
days. They are on by default; the ENTSO-E ones skip their
runs while there is no token. ENTSO-E allows 400 requests a minute per token and blocks it for about 10 minutes
beyond that: a run stops at once if that happens, and can simply be started again later. Runs that fail for
other reasons, such as an ENTSO-E outage, are tried again twice, 15 minutes apart.

Silver and gold follow by themselves: within a minute after bronze days change, Dagster rebuilds and tests exactly
the days that depend on them.

### What the gold tables hold
`gold.zone_hourly` has, per zone and hour, the day-ahead price, load, generation, renewable shares, residual load
(load minus wind and solar) and observed weather; `gold.national_hourly` adds the zones up for Italy, with a
load-weighted **price proxy** that is not the official PUN Index GME. Hours that lack a quarter-hour have no values,
and hours with suspect load are marked (`load_suspect`). See [ADR 0011](docs/adr/0011-entsoe-silver-gold.md).

ENTSO-E does not see all of Italy's generation. Compared with Terna's balance for 2025
([monthly report, December 2025](https://www.rinnovabili.it/wp-content/uploads/2026/01/Rapporto_mensile_dicembre_25_8de58e4159b881a.pdf)):

| 2025 | Terna | These tables |
|---|---|---|
| Renewable share of production | 47.7% | 43.8% |
| Renewable share of demand (load) | 41.1% | 35.0% |

Wind and geothermal match Terna within 1%; solar and hydro reach about three quarters of Terna's, and bioenergy 42%,
which lowers the shares. *Derived from ENTSO-E Transparency Platform data.*
Two more schedules compact the Iceberg tables and remove old snapshots and orphan files.

Every hour, checks look for missing days in the bronze and gold tables. To get alerts by email, set
`ALERT_SMTP_USER`, `ALERT_SMTP_PASSWORD` (a Gmail App Password) and `ALERT_EMAIL_TO` in `.env`, then `make up`. You
get one email when a check starts failing, one when it recovers, and a summary every day at 08:30 UTC
([ADR 0012](docs/adr/0012-quality-and-alerting.md)). Without them, alerts only go to the Dagster log.

To run dbt by hand, for example after changing a model:

```bash
make dbt-build                                     # the last 14 days
make dbt-build ARGS="--vars 'full_rebuild: true'"  # everything
```

## Stream meter readings
```bash
make stream        # start Kafka, 1,000 simulated smart meters and PV inverters, the Spark job, its checks and silver
make stream-smoke  # write to and read from Kafka
make stream-down   # stop them, their checks and silver again, the rest keeps running
```

The panels follow the weather forecast of their zone, so load weather first. Events go to the topic `meter-readings`
(`localhost:9094` from the host). What they look like is defined in the
[data contract](quality/contracts/meter-reading.v1.schema.json). Some are late, duplicated or broken on purpose.

A Spark job writes them to Iceberg every minute:

| Table in `bronze` | What |
|---|---|
| `meter_readings` | Valid readings, each once |
| `meter_readings_quarantine` | Valid, but the event time is more than 5 minutes ahead of the arrival or 2 hours behind it |
| `meter_readings_rejected` | Events that break the contract, with the reason. Also sent to the topic `meter-readings-dlq` |

Every 6 hours, dbt builds silver from them: each event once with its clock corrected and the energy since the
device's previous reading (`silver.meter_readings`), each device's clock per day (`silver.meter_clock_daily`), and
import, export, net and generation per zone, device type and quarter-hour (`silver.meter_energy_15min`). Events are
kept for 30 days, the quarter-hours and clock days for good ([ADR 0013](docs/adr/0013-silver-meter-readings.md)).

To watch the events:

```bash
docker exec eurogrid-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic meter-readings
```

The simulator has a small control API on `127.0.0.1:8090`, with no authentication, so it is only published on this
machine. The simulator starts with the container. Its settings can change only while it is stopped; settings left out
keep their value, and the rest come from `.env` again when the container restarts:

```bash
curl localhost:8090/status        # running or stopped, devices, interval, fault preset, events sent, events/s
curl -X POST localhost:8090/stop
curl -X PUT localhost:8090/config -H 'Content-Type: application/json' \
  -d '{"devices": 200, "interval_s": 30, "fault_preset": "chaos", "seed": 2}'
curl -X POST localhost:8090/start
```

`fault_preset` is `clean` (no faults), `default` (the rates in `.env`) or `chaos` (five times those rates). At most
1,000 devices and an interval of at least 10 s: the memory budget is measured for that. The API refuses more, and says
why. Its documentation is at `localhost:8090/docs`.

To simulate a past period with the weather that was observed, and store it in `bronze.meter_readings_replay` and the
quarantine and rejected tables next to it:

```bash
make replay START=2026-06-01 END=2026-06-02
```

A replay has its own topic and tables, so it can run next to the live simulator. Replaying a period again replaces it.
Two hours of 1,000 devices take about two minutes. `SPEED=60` sends the events at 60 times the normal speed instead,
to watch them arrive in the topic `meter-readings-replay`.

Settings are in `.env`.

## Dashboard
A local Streamlit dashboard on the gold tables and the aggregated meter tables, on http://127.0.0.1:8501:

```bash
make dashboard              # start the stack and the dashboard
make dashboard-down         # stop the dashboard, the rest keeps running
make dashboard-screenshots  # screenshot every page at 1440x900 and 1920x1080 into screenshots/
```

- **Overview:** Italy today and tomorrow at a glance: tomorrow's price, the renewable share and residual-load peak
  of the latest complete day, the meter fleet's energy today, data freshness and pipeline health, each with its
  change and a 14-day sparkline.
- **Market:** when prices are high (a heatmap of hour against date), when the zones split (the zonal spread), and
  how price falls as the renewable share rises; residual load and price on one time axis.
- **Renewables vs weather:** a zone's wind and solar power curves against observed weather, and output with the
  weather over time. ERA5 observations arrive about 6 days late; the forecast covers the recent days, dashed.
- **Meter fleet:** devices reporting, net import, export share and clock corrections; the daily profile of net
  import, import and export, clock verdicts and data quality per day.

The sidebar's period and zones apply to every page but the Overview, which hides them. After `make stream-down`, the
stream's checks are paused rather than failing, so a stack stopped on purpose shows healthy. Times are Rome time, with
UTC in the tooltips; each page says how far its data goes, and warns when a source is later than its schedule. Every
chart has a caption on how to read it and a table of its numbers. Every page draws in under 2 s, even the first after
a restart; results are cached for five minutes, and the container stays under 0.4 GB. It is local only: it has no
authentication, and ENTSO-E data must not be republished ([ADR 0014](docs/adr/0014-local-dashboard.md),
[spec](docs/dashboard-spec.md)).

## Price forecast
A day-ahead price forecast for the seven zones, issued as if on the day before at 10:00 Rome time, before the noon
auction. Every input must have been published by then: an as-of feature builder drops whatever was not, and a test
plants values in the future to prove it ([spec](docs/ml-spec.md), [ADR 0015](docs/adr/0015-day-ahead-price-forecast.md)).

```bash
make backtest            # walk-forward backtest of the chosen model on the validation window, about 2 minutes
make backtest-compare    # every variant on the validation window, about 10 minutes
make backtest-challenger # a first look at the challenger, which the live days decide
make mlflow              # the MLflow UI on http://127.0.0.1:5000, to browse the runs
make mlflow-down         # stop it; runs and artifacts are kept
make retrain             # train and register the model now; the first run makes the "champion"
```

In production, Dagster forecasts tomorrow at 10:00 Rome time with the champion of MLflow's model registry and writes
`gold.price_forecast`, with the model version and both baselines on every row. When the prices arrive,
`gold.price_forecast_evaluation` scores it, and a check warns by email when the skill against last week, over 14 days,
drops below 0. On the first of each month a retraining registers a new version, which becomes the champion only if it
is no worse on the month just ended. Until `make retrain` has made the first champion, the daily forecast fails.

A challenger, which also sees the TSO's day-ahead load forecast, forecasts every day next to the champion. The live
days decide: after 28 of them from 7 January, holidays left out, it replaces the chosen model only if its error is at
least 1 % lower and a Diebold-Mariano test agrees (p < 0.10). On a day the load forecast is late it uses the
champion's forecast, and the monthly gate still has to pass it ([ADR 0016](docs/adr/0016-load-forecast-challenger.md)).

One LightGBM model covers every zone. Before each test month it is retrained on every day before it. Runs go to
MLflow (SQLite on a volume, artifacts in the SeaweedFS bucket `mlflow`); the UI is not part of `make up`, and uses
about 0.45 GB while it runs. The backtest container peaks at about 0.6 GB.

Results are given as skill, `1 - MAE_model / MAE_baseline`, because the forecasts derive from ENTSO-E data and stay
local. Variants were compared on December 2025 to August 2026 only; the winner, which forecasts the change from
yesterday's price and also sees Italy-wide wind and sun, then ran once on a held-out September to November 2026.
On the holdout, skill is **0.14 against the same hour yesterday** and **0.32 against the same hour last week**, no
better than the first model: the 5 % gain found on validation came from the sunny months. Most of the gain over
yesterday is on Mondays and Saturdays, when yesterday was a different kind of day; in the small hours the model is
still worse than yesterday's price. With no gas price, it follows changes in the price level late (ADR 0015).

## Documentation
- [Architecture](docs/architecture.md)
- Decisions: [uv workspace](docs/adr/0001-uv-workspace.md), [SeaweedFS](docs/adr/0002-local-object-store.md),
  [Lakekeeper and vended credentials](docs/adr/0003-iceberg-catalog.md),
  [ENTSO-E client](docs/adr/0004-entsoe-client.md), [weather data](docs/adr/0005-open-meteo.md),
  [bronze writes](docs/adr/0006-bronze-writes.md), [silver weather](docs/adr/0007-silver-weather.md),
  [Kafka and JSON events](docs/adr/0008-kafka-and-json-events.md),
  [meter simulator](docs/adr/0009-meter-simulator.md), [Spark streaming](docs/adr/0010-spark-streaming.md),
  [ENTSO-E silver and gold](docs/adr/0011-entsoe-silver-gold.md),
  [quality checks and alerting](docs/adr/0012-quality-and-alerting.md),
  [silver meter readings](docs/adr/0013-silver-meter-readings.md),
  [local dashboard](docs/adr/0014-local-dashboard.md),
  [day-ahead price forecast](docs/adr/0015-day-ahead-price-forecast.md) ([spec](docs/ml-spec.md)),
  [load forecast challenger](docs/adr/0016-load-forecast-challenger.md)

## Data sources
- Electricity: **source: [ENTSO-E Transparency Platform](https://transparency.entsoe.eu/)**. Day-ahead prices,
  actual load and generation are not on ENTSO-E's
  [list of data available for free re-use](https://eepublicdownloads.entsoe.eu/clean-documents/mc-documents/transparency-platform/List_of_Data_available_for_reuse.pdf):
  their owners (Terna and the power exchange) must agree before anyone republishes them. This repository therefore
  holds no real values: the pipeline loads them into your local lakehouse, and the test fixtures keep the real
  structure with generated values ([ADR 0004](docs/adr/0004-entsoe-client.md)).
- Weather: [Open-Meteo.com](https://open-meteo.com/) ([CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)),
  free for non-commercial use
- Location of the weather points: [OpenStreetMap contributors](https://www.openstreetmap.org/copyright) (ODbL) and
  the [WRI Global Power Plant Database](https://github.com/wri/global-power-plant-database) (CC BY 4.0)
