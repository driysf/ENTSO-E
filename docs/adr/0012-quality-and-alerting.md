# 0012: Data quality checks and alerting

- Status: accepted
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

The cursor remembers each alert once its email is sent. If Gmail refuses one, the sensor logs it and stops there;
the next tick sends that one and those after it, never the ones already sent.

### Stream checks, every 5 minutes while the stream runs
Five checks on `bronze.meter_readings`, which Spark writes, so Dagster knows it as an external asset. One run reads the
last hour of the readings, quarantine and rejected tables once, and asks Kafka for its end offsets. Their thresholds
come from the soak tests (ADR 0010): 100 messages a second, 0.70% quarantined, 0.50% rejected.

| Check | Fails when |
|---|---|
| `stream_fresh` | The newest batch started more than 5 minutes ago |
| `stream_volume` | Fewer than half the expected messages (45,000 of 90,000) arrived in 15 minutes |
| `quarantine_rate` | More than 2% of the last hour's messages went to quarantine, about 3 times the soak's rate |
| `rejected_rate` | More than 1.5% of them broke the contract, 3 times the soak's rate |
| `stream_lag` | Kafka holds more than 60,000 messages (10 minutes) that are not in the tables yet |

- **The windows end 5 minutes ago.** With a batch a minute, what arrived later may not be written yet.
- **A rate needs at least 10,000 messages**, about 2 minutes of the stream. With fewer, it says little, so the rate
  checks pass and say they did not judge; the volume check fails instead.
- **Lag is measured against the tables, not Spark's checkpoint.** The highest offset stored per partition, in any of
  the three tables, is what has really been written; the checkpoint is in the stream job's volume, which Dagster
  cannot read.
- **`make stream` starts their schedule and `make stream-down` and `make down` stop it**, with the Dagster CLI, so a
  deliberate stop does not alert and a crash does. The schedule is off by default, since `make up` starts no stream.
  The same five checks then keep their last state until the stream runs again.

On 2026-12-19, with the live stream: a run took 5 seconds and every check passed. The stream job was then stopped
without `make stream-down`; the next run, 9 minutes later, failed `stream_fresh` and `stream_lag` and the sensor
sent their FAIL alerts.

## Consequences
- Turning the stack on after a pause sends FAIL emails for the days it missed, then RECOVERED once the schedules
  catch up. On 2026-12-19, after three days off, all checks passed again within ten minutes.
- New checks need no change to the alerting: every asset check is watched.
- Thresholds and due times are code (`checks.py`), reviewed like the rest.
