FROM python:3.12-slim AS base
COPY --from=ghcr.io/astral-sh/uv:0.13.15 /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_NO_CACHE=1 PATH=/app/.venv/bin:$PATH
# The members that the dashboard, simulator and Spark images run. LightGBM and MLflow (ml), Dagster
# (orchestration) and dbt (transform) go only into the images that orchestrate or train (ADR 0015).
ENV APP_PACKAGES="--package eurogrid-dashboard --package eurogrid-ingestion --package eurogrid-streaming"
# What those images add: the GNU OpenMP runtime that LightGBM's wheel needs, and every member.
ENV INSTALL_ALL="apt-get update && apt-get install --yes --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/* && uv sync --frozen --all-packages --no-dev"
# Downloaded at build time, so that an image always runs the extensions it was tested with.
ENV INSTALL_DUCKDB_EXTENSIONS="import duckdb; duckdb.execute('INSTALL iceberg; INSTALL httpfs; INSTALL avro')"
WORKDIR /app

# Dependencies first, so that code changes do not reinstall them.
COPY pyproject.toml uv.lock ./
COPY dashboard/pyproject.toml dashboard/
COPY ingestion/pyproject.toml ingestion/
COPY ml/pyproject.toml ml/
COPY orchestration/pyproject.toml orchestration/
COPY streaming/pyproject.toml streaming/
COPY transform/pyproject.toml transform/
RUN uv sync --frozen --no-dev --no-install-workspace $APP_PACKAGES

COPY dashboard dashboard
COPY ingestion ingestion
COPY ml ml
COPY orchestration orchestration
COPY streaming streaming
COPY transform transform
RUN uv sync --frozen --no-dev $APP_PACKAGES

# Java and the jars that PySpark does not include. Their versions belong to the PySpark version.
FROM base AS spark-base
RUN apt-get update && apt-get install --yes --no-install-recommends openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/* && mkdir /opt/spark-jars
ADD --chmod=644 --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar /opt/spark-jars/
ADD --chmod=644 --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar /opt/spark-jars/
ADD --chmod=644 --checksum=sha256:94f9514f64b319aa31c3b2061bf2fb75700f82e14845fda71337a13696855710 \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.4/spark-sql-kafka-0-10_2.13-4.1.4.jar /opt/spark-jars/
ADD --chmod=644 --checksum=sha256:b641257bf720279865206a9cd8d69691c8004bc18e653829c6e1aa1d748c6716 \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.4/spark-token-provider-kafka-0-10_2.13-4.1.4.jar /opt/spark-jars/
ADD --chmod=644 --checksum=sha256:7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9 \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar /opt/spark-jars/
ADD --chmod=644 --checksum=sha256:5273c8bc8c0dca2211175c0d27efbd7228efae99689aac001a8e1ef8e872e9ef \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar /opt/spark-jars/
ENV SPARK_JARS=/opt/spark-jars/*

FROM spark-base AS spark
COPY quality quality
RUN useradd --create-home spark && install -d -o spark /app/checkpoints
USER spark
ENV CONTRACT_FILE=/app/quality/contracts/meter-reading.v1.schema.json CHECKPOINT_DIR=/app/checkpoints
CMD ["python", "-m", "eurogrid_streaming.bronze"]

FROM spark-base AS test
RUN sh -c "$INSTALL_ALL" && uv sync --frozen --all-packages && python -c "$INSTALL_DUCKDB_EXTENSIONS"
COPY quality quality
COPY tests tests

FROM base AS simulator
RUN useradd --create-home simulator && install -d -o simulator /app/state
USER simulator
EXPOSE 8090
CMD ["python", "-m", "eurogrid_streaming.control"]

FROM base AS dashboard
RUN useradd --create-home dashboard
USER dashboard
RUN python -c "$INSTALL_DUCKDB_EXTENSIONS"
# Streamlit reads its settings from .streamlit in the working directory.
WORKDIR /app/dashboard
EXPOSE 8501
# The launcher opens the catalog connection while Streamlit starts (serve.py).
CMD ["python", "-m", "eurogrid_dashboard.serve"]

FROM base AS ml
RUN sh -c "$INSTALL_ALL"
# /mlflow holds the SQLite file of the runs; a new volume takes its owner from here.
RUN useradd --create-home ml && install -d -o ml /mlflow
USER ml
RUN python -c "$INSTALL_DUCKDB_EXTENSIONS"
CMD ["python", "-m", "eurogrid_ml.backtest"]

FROM spark-base AS dagster
# The daily forecast and the monthly retraining run here.
RUN sh -c "$INSTALL_ALL"
ENV DAGSTER_HOME=/opt/dagster
# dbt writes its artifacts next to the project.
RUN useradd --create-home dagster && install -d -o dagster /opt/dagster && chown -R dagster transform
COPY infra/docker/dagster/dagster.yaml infra/docker/dagster/workspace.yaml /opt/dagster/
USER dagster
# Dagster reads the dbt models from the manifest that `dbt parse` writes.
RUN python -c "$INSTALL_DUCKDB_EXTENSIONS" && cd transform && dbt parse
