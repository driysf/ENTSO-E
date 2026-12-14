# 0001: One uv workspace for all Python modules

- Status: accepted
- Date: 2026-12-14

## Context
The platform has several Python modules (ingestion, transform, orchestration, later streaming, quality and ml).
We need to decide how their dependencies are declared, locked and installed.

## Options
1. **One project for everything.** Simple, but nothing shows which module needs which dependency.
2. **One venv and lockfile per module.** Full isolation, but six environments to sync, six lockfiles to upgrade,
   and shared code has to be published or path-installed between them.
3. **A uv workspace.** Each module declares its own dependencies; one `uv.lock` and one `.venv` cover them all.

## Decision
Option 3. The root `pyproject.toml` holds the workspace and the shared dev tools. Members are added when their
phase starts; today they are `ingestion`, `transform` and `orchestration`.

`transform` is a dbt project rather than a Python package, so it only declares dependencies.

## Consequences
- One `uv sync --all-packages` gives a complete environment, and versions cannot drift between modules.
- All members must agree on a single version of every dependency. If a later module cannot (PySpark or MLflow
  are the likely candidates), it leaves the workspace and gets its own lockfile, recorded in a new ADR.
- Because everything resolves together, Dagster runs as a single code location from a single image.
- A module can import a dependency it forgot to declare, because the environment is shared.
