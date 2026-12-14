FROM python:3.12-slim AS base
COPY --from=ghcr.io/astral-sh/uv:0.13.15 /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_NO_CACHE=1 PATH=/app/.venv/bin:$PATH
# Downloaded at build time, so that an image always runs the extensions it was tested with.
ENV INSTALL_DUCKDB_EXTENSIONS="import duckdb; duckdb.execute('INSTALL iceberg; INSTALL httpfs; INSTALL avro')"
WORKDIR /app

# Dependencies first, so that code changes do not reinstall them.
COPY pyproject.toml uv.lock ./
COPY ingestion/pyproject.toml ingestion/
COPY orchestration/pyproject.toml orchestration/
COPY streaming/pyproject.toml streaming/
COPY transform/pyproject.toml transform/
RUN uv sync --frozen --all-packages --no-dev --no-install-workspace

COPY ingestion ingestion
COPY orchestration orchestration
COPY streaming streaming
COPY transform transform
RUN uv sync --frozen --all-packages --no-dev

FROM base AS test
RUN uv sync --frozen --all-packages && python -c "$INSTALL_DUCKDB_EXTENSIONS"
COPY quality quality
COPY tests tests

FROM base AS simulator
RUN useradd --create-home simulator && install -d -o simulator /app/state
USER simulator
CMD ["python", "-m", "eurogrid_streaming"]

FROM base AS dagster
ENV DAGSTER_HOME=/opt/dagster
# dbt writes its artifacts next to the project.
RUN useradd --create-home dagster && install -d -o dagster /opt/dagster && chown -R dagster transform
COPY infra/docker/dagster/dagster.yaml infra/docker/dagster/workspace.yaml /opt/dagster/
USER dagster
# Dagster reads the dbt models from the manifest that `dbt parse` writes.
RUN python -c "$INSTALL_DUCKDB_EXTENSIONS" && cd transform && dbt parse
