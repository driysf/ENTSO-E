# 0002: SeaweedFS as the local object store

- Status: accepted
- Date: 2026-12-14

## Context
The local stack needs an S3-compatible store for Iceberg data. MinIO was the original choice, but its repository
is archived, and its official images can no longer be pulled from Docker Hub.

The store must also offer an STS `AssumeRole` endpoint, because the catalog vends temporary credentials
(see [ADR 0003](0003-iceberg-catalog.md)).

## Options
1. **SeaweedFS**: Apache 2.0, actively released, S3 and STS in one container.
2. **A MinIO rebuild or fork** (Chainguard, Silo): closest to the original plan, but ties the project to a
   third party maintaining an archived code base.

## Decision
SeaweedFS, pinned to a release and run with `weed mini`, a single process meant for development.

## Consequences
- Local and AWS use the same S3 API, so moving to S3 changes the warehouse definition, not the pipelines.
- The gateway enforces access keys, but SeaweedFS's internal ports (filer, master, admin) have no
  authentication. Only the S3 port is published, and only on localhost. Any container on the compose network can
  reach the internal ports, which is acceptable on a laptop and nowhere else.
