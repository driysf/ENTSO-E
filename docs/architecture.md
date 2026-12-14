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

The Dagster code location is still empty, so today only the smoke test follows steps 1 to 4.

## ENTSO-E ingestion
```mermaid
flowchart LR
    api[ENTSO-E API] -- "one zone, one UTC day" --> client[client]
    client -- "XML, unmodified" --> raw[(raw bucket)]
    raw --> parser[parser] --> rows[typed rows]
    rows -. next step .-> bronze[(Iceberg bronze)]
```

Responses are stored before they are parsed, so bronze can be rebuilt without calling the API again
([ADR 0004](adr/0004-entsoe-client.md)). The client is **unverified** until it has been tested on real responses.

## Services

| Service | Role |
|---|---|
| `postgres` | Two databases: `dagster` (runs, schedules) and `catalog` (Lakekeeper) |
| `seaweedfs` | S3 storage (buckets `lakehouse` for Iceberg and `raw` for API responses) and the STS endpoint that issues temporary credentials |
| `lakekeeper-migrate` | One-shot: applies the catalog's database migrations |
| `lakekeeper` | Iceberg REST catalog |
| `lakekeeper-init` | One-shot: bootstraps the catalog and registers the `lakehouse` warehouse |
| `dagster-code` | Loads the project's code, and is where runs execute |
| `dagster-webserver`, `dagster-daemon` | UI, and schedules, sensors and backfills |
| `smoke` | Integration test, only started by `make smoke` |
