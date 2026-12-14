COMPOSE := docker compose --env-file .env -f infra/docker/docker-compose.yml
STREAMING := kafka kafka-topics

.DEFAULT_GOAL := help
.PHONY: help setup lint format test smoke stream stream-smoke stream-down dbt-parse dbt-build up down clean logs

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
	uv run --all-packages pytest -m "not integration and not streaming"

dbt-parse: ## Check the dbt project without running it (needs no stack)
	uv run --all-packages dbt parse --warn-error --project-dir transform --profiles-dir transform

dbt-build: ## Build and test the dbt models on the running stack (ARGS="--vars ..." for options)
	$(COMPOSE) build dagster-code
	$(COMPOSE) run --rm dbt build $(ARGS)

.env:
	cp .env.example .env

up: .env ## Build and start the local stack
	$(COMPOSE) up --detach --build --wait

down: ## Stop the local stack (data is kept)
	$(COMPOSE) --profile "*" down

clean: ## Stop the local stack and DELETE its data
	$(COMPOSE) --profile "*" down --volumes

logs: ## Follow the stack logs
	$(COMPOSE) --profile "*" logs --follow

smoke: ## Write with PyIceberg and read with DuckDB through the running catalog
	$(COMPOSE) run --rm --build smoke

stream: up ## Start the local stack and Kafka
	$(COMPOSE) up --detach --wait $(STREAMING)

stream-down: ## Stop Kafka, leave the rest running (data is kept)
	$(COMPOSE) rm --stop --force $(STREAMING)

stream-smoke: ## Write to and read from the running Kafka
	$(COMPOSE) run --rm --build smoke pytest -m streaming
