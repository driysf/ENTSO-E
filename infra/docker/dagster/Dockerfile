FROM python:3.12-slim AS base
COPY --from=ghcr.io/astral-sh/uv:0.13.15 /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_NO_CACHE=1 PATH=/app/.venv/bin:$PATH
WORKDIR /app

# Dependencies first, so that code changes do not reinstall them.
COPY pyproject.toml uv.lock ./
COPY ingestion/pyproject.toml ingestion/
COPY orchestration/pyproject.toml orchestration/
COPY transform/pyproject.toml transform/
RUN uv sync --frozen --all-packages --no-dev --no-install-workspace

COPY ingestion ingestion
COPY orchestration orchestration
COPY transform transform
RUN uv sync --frozen --all-packages --no-dev

FROM base AS test
RUN uv sync --frozen --all-packages
COPY tests tests

FROM base AS dagster
ENV DAGSTER_HOME=/opt/dagster
RUN useradd --create-home dagster && install -d -o dagster /opt/dagster
COPY infra/docker/dagster/dagster.yaml infra/docker/dagster/workspace.yaml /opt/dagster/
USER dagster
