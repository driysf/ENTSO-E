COMPOSE := docker compose --env-file .env -f infra/docker/docker-compose.yml
STREAMING := kafka kafka-topics simulator bronze-stream

.DEFAULT_GOAL := help
.PHONY: help setup lint format test test-spark test-recorded record-entsoe entsoe-fixtures smoke stream stream-down replay stream-smoke soak soak-replay dbt-parse dbt-build dashboard dashboard-down dashboard-screenshots backtest backtest-compare backtest-challenger mlflow mlflow-down retrain up down clean logs

help: ## List the available commands
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "%-12s %s\n", $$1, $$2}'

setup: ## Install the workspace and the git hooks
	uv sync --all-packages
	uv run --all-packages pre-commit install

lint: ## Run ruff and mypy
	uv run --all-packages ruff check .
	uv run --all-packages ruff format --check .
	uv run --all-packages mypy

format: ## Fix formatting and auto-fixable lint errors
	uv run --all-packages ruff check --fix .
	uv run --all-packages ruff format .

test: ## Run the unit tests
	uv run --all-packages pytest -m "not integration and not streaming and not spark and not recorded"

test-spark: ## Run the tests that need Spark, in a container with Java
	$(COMPOSE) build smoke
	$(COMPOSE) run --rm --no-deps smoke pytest -m spark

record-entsoe: ## Record real ENTSO-E responses into a git-ignored folder (needs the token in .env)
	uv run --all-packages --env-file .env python tests/fixtures/entsoe/record.py

entsoe-fixtures: ## Make the committed ENTSO-E fixtures from the recordings, with generated values
	uv run --all-packages python tests/fixtures/entsoe/generate.py

test-recorded: ## Run the parser checks on the real recordings (after make record-entsoe)
	uv run --all-packages pytest -m recorded

dbt-parse: ## Check the dbt project without running it (needs no stack)
	uv run --all-packages dbt parse --warn-error --project-dir transform --profiles-dir transform

dbt-build: ## Build and test the dbt models on the running stack (ARGS="--vars ..." for options)
	$(COMPOSE) build dagster-code
	$(COMPOSE) run --rm dbt build $(ARGS)

.env:
	cp .env.example .env

up: .env ## Build and start the local stack
	$(COMPOSE) up --detach --build --wait

# The schedules that only make sense while the stream runs: its checks, the meter models and their
# compaction.
STREAM_SCHEDULES = failed=0; for name in check_stream_schedule build_meter_models_schedule \
	compact_meter_readings_schedule; do \
	$(COMPOSE) exec -T dagster-daemon dagster schedule $(1) $$name -w /opt/dagster/workspace.yaml \
	|| failed=1; done; exit $$failed

down: ## Stop the local stack (data is kept)
	-$(call STREAM_SCHEDULES,stop)
	$(COMPOSE) --profile "*" down

clean: ## Stop the local stack and DELETE its data
	$(COMPOSE) --profile "*" down --volumes

logs: ## Follow the stack logs
	$(COMPOSE) --profile "*" logs --follow

smoke: ## Write with PyIceberg and read with DuckDB through the running catalog
	$(COMPOSE) run --rm --build smoke

stream: up ## Start the local stack, Kafka and the meter simulator, its checks and the meter models
	$(COMPOSE) up --detach --build --wait $(STREAMING)
	$(call STREAM_SCHEDULES,start)

stream-down: ## Stop Kafka, the simulator, their checks and the meter models; leave the rest running
	-$(call STREAM_SCHEDULES,stop)
	$(COMPOSE) rm --stop --force $(STREAMING)

dashboard: up ## Start the local stack and the dashboard on http://127.0.0.1:8501
	$(COMPOSE) --profile dashboard up --detach --build --wait dashboard

dashboard-down: ## Stop the dashboard; leave the rest running
	$(COMPOSE) --profile dashboard rm --stop --force dashboard

PLAYWRIGHT := mcr.microsoft.com/playwright/python:v1.58.0-noble

dashboard-screenshots: ## Screenshot every dashboard page at 1440x900 and 1920x1080 into screenshots/
	docker run --rm --network eurogrid_default -v "$(CURDIR)/screenshots:/out" \
		-v "$(CURDIR)/dashboard/screenshots.py:/screenshots.py:ro" $(PLAYWRIGHT) \
		sh -c "pip install --quiet --break-system-packages playwright==1.58.0 && \
		python /screenshots.py http://dashboard:8501 /out $(PAGES)"

WINDOW ?= validation
backtest: up ## Walk-forward backtest of the chosen price forecast on WINDOW (validation, or holdout), in MLflow
	$(COMPOSE) build ml
	$(COMPOSE) run --rm ml python -m eurogrid_ml.backtest --window $(WINDOW)

backtest-compare: up ## Backtest every variant of the price forecast on the validation window, in MLflow
	$(COMPOSE) build ml
	$(COMPOSE) run --rm ml python -m eurogrid_ml.backtest --compare

backtest-challenger: up ## First look at the challenger on the validation window; the live days decide (ADR 0016)
	$(COMPOSE) build ml
	$(COMPOSE) run --rm ml python -m eurogrid_ml.backtest --challenger

mlflow: up ## Start the MLflow UI on http://127.0.0.1:5000
	$(COMPOSE) --profile mlflow up --detach --build --wait mlflow

mlflow-down: ## Stop the MLflow UI; runs and artifacts are kept
	$(COMPOSE) --profile mlflow rm --stop --force mlflow

retrain: up ## Retrain the price model now, as the monthly job does: the first run makes the champion
	$(COMPOSE) exec dagster-code dagster asset materialize --select ml/price_model -m eurogrid_orchestration.definitions

HOURS ?= 10
REFETCH_AFTER ?= 3
soak: ## Watch the running stream for HOURS (10), re-fetching 60 days of ENTSO-E after REFETCH_AFTER (3)
	uv run --all-packages python -m eurogrid_streaming.soak run --hours $(HOURS) --refetch-after $(REFETCH_AFTER)

EVENT_HOURS ?= 12
soak-replay: ## Replay EVENT_HOURS (12) of events in live-sized batches, as fast as Spark goes, and judge the job
	$(COMPOSE) build bronze-stream
	uv run --all-packages python -m eurogrid_streaming.soak --out .soak-replay replay --hours $(EVENT_HOURS) --refetch

SPEED ?= 0
replay: ## Simulate a past period into the replay tables (START=2026-06-01 END=2026-06-02, SPEED=0 = no limit)
	$(COMPOSE) build bronze-stream
	$(COMPOSE) --profile streaming --profile replay run --rm -e SIM_MODE=replay -e SIM_REPLAY_START=$(START) \
		-e SIM_REPLAY_END=$(END) -e SIM_REPLAY_SPEED=$(SPEED) replay

stream-smoke: ## Write to and read from the running Kafka
	$(COMPOSE) run --rm --build smoke pytest -m streaming
