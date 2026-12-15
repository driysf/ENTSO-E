# 0006: How bronze tables are written

- Status: accepted
- Date: 2026-12-14

## Context
Sources publish late, revise what they published, and sometimes answer with nothing. Any day must be safe to load
again, without duplicates and without losing data.

## Decisions
**One table per dataset, partitioned by UTC day.** The Iceberg partition is the same day as the Dagster partition.
Schemas are explicit and live in `eurogrid_ingestion/bronze.py`.

**Replace, do not merge.** A run deletes and rewrites the (zone, UTC day) pairs it has new rows for, in one atomic
Iceberg commit. Compared with an upsert, this also removes rows that a revision no longer contains, and needs no key
comparison. Readers see the old day or the new one, never a mix.

**No data never erases data.** A zone and day without rows, because the response was empty or not published yet, is
left as it was. The run logs a warning and counts these cases in its metadata. The trade-off: if a source really
withdraws a whole day, the old rows stay until someone deletes them.

**Up to 28 days per run** (30 for ENTSO-E, one request per zone). A backfill is split into runs of at most that
many days, and each run makes one commit. This
gives far fewer snapshots and container start-ups than one run per day. If a request fails for good, the whole run
fails and writes nothing to bronze, but the responses already fetched stay in the landing area.

**One writer per table.** Concurrent Iceberg commits to a table conflict, so each asset has a Dagster pool with a
limit of one run. Different tables load in parallel, except the three ENTSO-E tables: they share the pool
`entsoe_api`, so that one run at a time talks to ENTSO-E and the request rate stays under the token's limit
(ADR 0004).

**Failed ENTSO-E runs are tried again**, twice, 15 minutes apart, by a Dagster retry policy. The client already
tries each request five times; the policy waits out longer outages, like the gateway's HTTP 599s that made a run
fail during the full backfill (ADR 0004). The run keeps its pool slot while it waits, so no other ENTSO-E run starts
against a failing API. A blocked token (HTTP 429) is not tried again: that run fails at once. Weather runs have no
retry policy.

**Every schedule fetches a trailing window again**, in a single run. The weather schedules are on by default, the
ENTSO-E ones too since the client was verified (ADR 0004). The longest daily window must fit in dbt's
`lookback_days` (ADR 0007). After a long stop of the stack, backfill the days that no window covered; until then the
completeness test fails.

| Table | Every day at (UTC) | Days fetched, relative to today | Why |
|---|---|---|---|
| `day_ahead_prices` | 15:30 | -7 to +1 | Tomorrow's prices are out (seen at about 14:00 on 2026-12-15); corrections |
| `actual_load` | 06:00 | -7 to -1 | Revisions |
| `generation_per_type` | 06:15 | -7 to -1 | Revisions |
| `weather_observed` | 06:30 | -10 to -1 | ERA5 is published about six days late |
| `weather_forecast` | 06:45 | -2 to +1 | Lead 1 is only final once the day is over |

**Once a week, ENTSO-E fetches the last 60 days again**, on Sundays at 04:00 UTC, in two runs of 30 days per
dataset, for data published later than the daily windows reach. The full backfill found generation missing for
most of 2026-11-19 in every zone (ADR 0004); if ENTSO-E fills it in, this picks it up. The window is longer than
`lookback_days`: its changes reach silver because Dagster rebuilds exactly the bronze days that changed (ADR 0007),
not through a plain dbt run. Each week this rewrites 60 days of bronze and rebuilds the silver days that depend on
them; the six runs take about five minutes.

**Rebuild from raw.** With the run option `rebuild_from_raw: true`, an asset parses the latest landed response of
each day instead of calling the API. `ingested_at` is the time of the original fetch, so a rebuild with unchanged
code gives identical rows.

## Changing a schema
The write fails if the table in the catalog differs from the code. To change a schema:

1. Change the columns in `bronze.py`.
2. Drop the table, or evolve it with PyIceberg to the same schema.
3. If it was dropped, run the asset's full range with `rebuild_from_raw: true`.
4. Record the change below.

| Date | Table | Change |
|---|---|---|
| 2026-12-14 | all | Created |

## Consequences
- A successful run does not mean that all data was there. Its metadata says what was missing:
  - `zone_days_without_data`: pairs of zone and day that gave no rows at all
  - `dropped_hours`: rows skipped because a variable was null, including those of the days above
- Days are small (hundreds of rows), so files are far below the size Iceberg likes. Compaction may be worth adding
  when years of history are loaded.
