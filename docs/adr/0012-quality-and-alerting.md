# 0012: Data quality checks and alerting

- Status: accepted for the batch tables; the stream checks follow the soak test (ADR 0010)
- Date: 2026-12-19

## Context
Data can stop arriving without any run failing: a schedule that does not run, a source that is late, a stack that was
off for three days. Phase 2 asks for quality checks and alerts on stale or missing data, and CLAUDE.md asked us to
pick Soda or Great Expectations for them.

## Decisions

### No Soda or Great Expectations
What they would check is already covered, each in one place:

| What | Where |
|---|---|
| Events against their contract | JSON Schema, in the stream job (ADR 0008, ADR 0010) |
| Bronze schemas | Defined in code, compared with the catalog on every write and every hour |
| Keys, ranges, completeness, price limits | dbt tests on silver and gold (ADR 0007, ADR 0011), run as Dagster asset checks |
| Freshness | Dagster asset checks, below |

A third tool would repeat these rules in its own format, need its own runtime and connections to Iceberg, and report
outside Dagster. CLAUDE.md now names these tools instead.

### Freshness checks know when a day is due
Each bronze table and the hourly gold tables have a check, `recent_days_complete`, that requires every timestamp of
the last few days in every zone, once a day is due. It knows the schedules:

| Table | Due | Then |
|---|---|---|
| `day_ahead_prices` | Tomorrow's delivery day (Italian midnight to midnight) at 16:30 UTC | Fail |
| `actual_load`, `generation_per_type` | Yesterday (UTC) at 08:00 UTC | Warn; fail 24 hours later |
| `weather_observed` | The day 7 days ago, at 07:30 UTC (ERA5 runs about five days behind) | Fail |
| `weather_forecast` | Today, at 07:30 UTC | Fail |
| `gold.zone_hourly`, `gold.national_hourly` | As their sources, 30 minutes later, counting only hours with values | As their sources |

ENTSO-E is sometimes hours late with load and generation, so a first miss only warns. Periods in
`transform/reference/source_gaps.csv` are not required. A missing table fails its checks rather than raising.
`schema_matches_code` compares each bronze table in the catalog with the schema in code.

The checks run every hour, at :05, in their own job (`check_tables`), and not after each load: a load stays the same
run as before, and a table that stops being loaded is still checked. The gold checks also run in dbt's own runs, so
gold is judged again right after each rebuild. A failing check never fails a run.

### One email when a check starts failing, one when it recovers
Emails go through Gmail's SMTP server (port 587, STARTTLS) with an App Password, set in `.env` as `ALERT_SMTP_USER`,
`ALERT_SMTP_PASSWORD` and `ALERT_EMAIL_TO`. Without them, alerts only go to the Dagster log, so the stack needs no
account. Subjects start with `[eurogrid] FAIL`, `[eurogrid] RECOVERED` or `[eurogrid] HEARTBEAT`, for filters.

- **`alert_on_checks`**, every minute, reads the latest result of every asset check, the dbt tests included. Its
  cursor keeps each check's status, so a check that keeps failing sends nothing more. A check that errors goes from
  ok or warn to fail; one that passes again sends RECOVERED. Warnings send nothing at once.
- **The heartbeat**, at 08:30 UTC, lists every failing, warning and passing check. It comes after the morning loads
  and the 08:05 checks, so it carries the 08:00 warnings. When it does not arrive, Dagster, the stack or the email is
  down.
- **`alert_on_failed_runs`** emails about every run that fails, with the failed steps and a link. Step retries happen
  inside the run (ADR 0006), so this is after all of them.
- **A blocked token** (HTTP 429) tags its run. The email says that the block lasts about 10 minutes and what to look
  for. Other runs blocked within 30 minutes are not reported again.

The cursor only moves on once the emails are sent. If Gmail refuses one, the next tick sends it again.

### Stream checks (after the soak test)
Freshness, volume, rejected and quarantine rates and lag of the meter readings, every 5 minutes. Their thresholds will
come from the rates the soak test measures. `make stream-down` will turn them off, so a deliberate stop does not alert;
an unexpected one does.

## Consequences
- Turning the stack on after a pause sends FAIL emails for the days it missed, then RECOVERED once the schedules
  catch up. On 2026-12-19, after three days off, all checks passed again within ten minutes.
- New checks need no change to the alerting: every asset check is watched.
- Thresholds and due times are code (`checks.py`), reviewed like the rest.
