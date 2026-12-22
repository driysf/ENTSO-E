# CLAUDE.md — eurogrid-lakehouse

## What this project is
An open-source, portfolio-grade data platform for European electricity-market data.
It combines:
- **Batch data**: ENTSO-E Transparency Platform (load, generation per production type,
  cross-border flows, day-ahead prices), with Italy as the primary bidding zones,
  plus Open-Meteo weather (history + forecast).
- **Streaming data**: a synthetic smart-meter / PV-inverter simulator publishing events to Kafka.
- **Analytics + ML**: dbt models, a public dashboard, and a day-ahead price/load forecast.

The goal is to demonstrate senior data-engineering practice: clean architecture,
tests, data quality, IaC, CI/CD, and clear documentation of trade-offs.
Code quality and readability matter more than feature count.

## Target architecture
```
ENTSO-E API ─┐
Open-Meteo ──┼─> Dagster assets (batch ingest) ──> Iceberg bronze (SeaweedFS / S3)
             │
Meter sim ───┴─> Apache Kafka ──> Spark Structured Streaming ──> Iceberg bronze
                                                                         │
                                              dbt (silver → gold) <──────┘
                                                     │
                              DuckDB / ClickHouse serving ──> Dashboard
                                                     │
                                        MLflow forecast model (Dagster-scheduled)
```

## Stack (default choices; propose changes via an ADR, don't switch silently)
- Python 3.12, managed with **uv** as a single workspace (root `pyproject.toml`, one `uv.lock`, modules as
  members; see ADR 0001); lint/format with **ruff**; types checked with **mypy**; tests with **pytest**
- Orchestration: **Dagster** (software-defined assets)
- Streaming: **Apache Kafka** (official image, KRaft, single node) with JSON events described by a JSON Schema
  file (ADR 0008) + **Spark Structured Streaming**
- Table format: **Apache Iceberg** on **SeaweedFS** locally (ADR 0002), **S3** in the cloud, with **Lakekeeper**
  as the REST catalog (ADR 0003)
- Transformations: **dbt** (dbt-duckdb first; ClickHouse later if useful)
- Data quality: dbt tests, JSON Schema contracts, bronze schemas in code, and Dagster asset checks with email
  alerts; no Soda or Great Expectations (ADR 0012)
- ML: scikit-learn/LightGBM + **MLflow**
- Dev environment: Linux tooling (WSL2 Ubuntu on Windows)
- Infra: **Docker Compose** for local, **Terraform** for AWS
- CI/CD: **GitHub Actions**

## Repo layout
```
ingestion/        # API clients + Dagster assets for batch sources
streaming/        # meter simulator (producer) + Spark streaming jobs
transform/        # dbt project
quality/          # data contracts / checks
ml/               # forecast training + inference
dashboard/        # local Streamlit dashboard (ADR 0014)
orchestration/    # Dagster definitions, schedules, sensors
infra/
  docker/         # docker-compose + service configs
  terraform/      # AWS modules
docs/
  adr/            # Architecture Decision Records (NNNN-title.md)
  architecture.md
tests/            # unit + integration tests mirroring the package layout
```

## Commands
- `make setup`: install the workspace and the git hooks
- `make up` / `make down`: start/stop the local stack (docker compose)
- `make test`: run the unit tests
- `make test-spark`: run the tests that need Spark, in a container with Java
- `make record-entsoe` / `make test-recorded`: record real ENTSO-E responses (git-ignored) and test the parser on them
- `make entsoe-fixtures`: make the committed ENTSO-E fixtures from the recordings, with generated values
- `make smoke`: run the integration smoke test against the running stack
- `make stream` / `make stream-down`: start/stop the streaming services on top of the local stack, and their checks
- `make replay START=... END=...`: simulate a past period into the replay tables, next to the live one
- `make stream-smoke`: run the Kafka integration tests
- `make soak HOURS=10 REFETCH_AFTER=3`: watch the running stream for hours and judge it (ADR 0010)
- `make soak-replay EVENT_HOURS=12`: the same judgement in under an hour, on a replay in live-sized batches
- `make lint`: ruff + mypy
- `make dbt-parse`: check the dbt project without running it (no stack needed)
- `make dbt-build`: dbt build (models + tests) on the running stack
- `make dashboard` / `make dashboard-down`: start/stop the local Streamlit dashboard on 127.0.0.1:8501
- `make dashboard-screenshots`: screenshot every dashboard page (git-ignored `screenshots/`) for visual QA
- `make backtest WINDOW=validation`: walk-forward backtest of the chosen price forecast, tracked in MLflow;
  `WINDOW=holdout` is run once, after the choice (ADR 0015)
- `make backtest-compare`: backtest every variant of the price forecast on the validation window
- `make backtest-challenger`: a first look at the challenger on the validation window (ADR 0016)
- `make mlflow` / `make mlflow-down`: start/stop the MLflow UI on 127.0.0.1:5000
- `make retrain`: retrain the price model now, as the monthly job does (the first run makes the champion)
Keep the Makefile up to date whenever a new routine command is introduced.

## Rules for working in this repo
- **Secrets**: the ENTSO-E token and any cloud credentials live only in `.env` (git-ignored).
  Keep `.env.example` updated with placeholder values. Never hardcode or log secrets.
- **Work in small steps**: one logical change per commit, with a conventional commit message
  (`feat:`, `fix:`, `chore:`, `docs:`, `test:`).
- **Plan first** for any multi-file change: outline the approach, then implement.
- **Tests are required**: every API client, parser and transformation gets unit tests.
  Mock HTTP calls in unit tests; use recorded fixtures (`tests/fixtures/`) of real API responses.
- **Idempotency**: batch ingestion must be safely re-runnable for any date range
  (partitioned by date, upsert/overwrite by partition, no duplicates).
- **Timezones**: store all timestamps in UTC; convert to Europe/Rome only in gold/presentation models.
- **Respect API limits**: retries with exponential backoff, request chunking by date range,
  and a polite rate limit for ENTSO-E.
- **Schemas are explicit**: define bronze schemas in code; schema changes need a migration note.
- **Docs as you go**: when a significant design choice is made, add an ADR in `docs/adr/`.
  Update the README "How to run" section whenever setup changes.
- **Local-first**: everything must run on a laptop, with no cloud account required. `make up` starts the batch
  stack; `make stream` adds the streaming services, which use more memory (ADR 0008).
  The cloud deployment is optional and must be fully destroyable with `terraform destroy`.
- Don't add a dependency without a short justification in the PR/commit message.

## Phases and definition of done

### Phase 1: batch lakehouse (local) (done)
- [x] Repo scaffold, uv project, ruff/mypy/pytest, Makefile, pre-commit
- [x] Docker Compose: SeaweedFS + Lakekeeper (Iceberg REST catalog) + Dagster
- [x] ENTSO-E client (day-ahead prices, actual load, generation per type) for Italian bidding zones
- [x] Open-Meteo client (hourly weather for a few points per zone)
- [x] Dagster assets writing partitioned Iceberg bronze tables, backfillable by date
- [x] dbt silver/gold models: hourly generation mix, renewable share, price vs. renewable share
- [x] dbt tests + README with an architecture diagram
**Done when:** `make up` then a backfill of 30 days produces queryable gold tables, and the tests pass.

### Phase 2: streaming (done)
- [x] Meter/inverter simulator (configurable number of devices and event rate, realistic PV curve,
      late and out-of-order events, occasional bad records)
- [x] Kafka in compose; Spark Structured Streaming job to Iceberg with watermarking + dead-letter topic
- [x] Data contracts on bronze; quality checks + alerting on stale/missing data
**Done when:** the stream runs continuously, bad records land in the DLQ, and throughput is measured and documented.

### Phase 3: cloud + CI/CD
- [ ] Terraform: S3, IAM, compute for Dagster/streaming (keep costs minimal; document the estimate)
- [ ] GitHub Actions: lint, tests, dbt build on PRs; deploy on main
      (lint, unit tests and dbt parse done; dbt build and deploy missing)
**Done when:** a fresh AWS account can deploy and destroy the stack from the README instructions.

### Phase 4: ML + presentation
- [ ] Day-ahead price (or load) forecast, tracked in MLflow, retrained on a schedule by Dagster
- [ ] Public dashboard (Grafana / Evidence / Streamlit; choose in an ADR)
      (ENTSO-E prices, load and generation may not be republished without the owners' agreement: ADR 0004)
- [ ] `docs/architecture.md` + a "design decisions & trade-offs" section in the README
**Done when:** the README tells the full story in 5 minutes of reading.
