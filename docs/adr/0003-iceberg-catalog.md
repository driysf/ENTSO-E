# 0003: Lakekeeper as the Iceberg catalog, with vended credentials

- Status: accepted
- Date: 2026-12-14

## Context
PyIceberg, DuckDB and later Spark must share the same tables, so we need an Iceberg REST catalog. We also have to
decide how those clients get access to the files behind a table.

## Decision 1: Lakekeeper
| Option | Assessment |
|---|---|
| **Lakekeeper** | Small service backed by Postgres, which Dagster needs anyway. Can run without authentication locally. |
| Apache Polaris | Better-known project, but needs more authentication setup, even locally. |
| `apache/iceberg-rest-fixture` | Simplest, but it is a test fixture rather than a catalog to build on. |

## Decision 2: vended credentials, not remote signing
Both approaches keep the storage key out of the clients:

- **Vended credentials**: when a client loads a table, Lakekeeper calls STS `AssumeRole` and returns temporary
  credentials limited to that table's files.
- **Remote signing**: the client holds no credentials and asks Lakekeeper to sign every S3 request.

We use vended credentials, and remote signing is switched off in the warehouse, because:

1. **DuckDB needs it.** Its Iceberg extension requests vended credentials and does not implement remote signing.
   dbt-duckdb builds our silver and gold models, so this alone decides it.
2. **Fewer round trips.** Remote signing adds a catalog call per S3 request. Vending adds one per table load.
3. **Same model on AWS**, where Lakekeeper can assume a real IAM role.

The cost is that the object store must support STS, and that a leaked credential works until it expires (one hour).
With remote signing there would be nothing to leak.

## Consequences
- Only Lakekeeper holds the key to the Iceberg bucket. It is stored encrypted in Postgres.
- `make smoke` writes a table with PyIceberg, checks that the credentials are temporary, and reads the table from
  DuckDB through the catalog.
- The catalog gives every client the same S3 endpoint, `http://seaweedfs:8333`, which only resolves inside the
  compose network. Iceberg clients therefore run in containers, including the smoke test.
- The warehouse is registered once. Changing the S3 key in `.env` later does not update it: run `make clean`
  (which deletes the data) or update the warehouse through Lakekeeper's API.
- The catalog itself has no authentication locally. A cloud deployment must enable it.
