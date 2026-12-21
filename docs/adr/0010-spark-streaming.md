# 0010: Spark job from Kafka to Iceberg bronze

- Status: accepted
- Date: 2026-12-15

## Context
The simulator (ADR 0009) sends readings to Kafka. Some break the contract, some come late or twice, and some devices
have wrong clocks. The job that writes them to Iceberg runs for days, gets restarted, and must not lose or repeat
readings.

## What Spark decides, and what dbt decides
Spark handles what can be judged from one event and a short memory of IDs. Everything that needs the history of a
device waits for silver.

| Check | Where | What happens |
|---|---|---|
| Breaks the contract | Spark | Dead-letter topic, with the reason |
| Event time is impossible or too old | Spark | Quarantine table, with the reason |
| Repeated `event_id` | Spark | Dropped |
| Counter reset, drifting clock, local time sent as UTC | dbt silver | Flagged, never dropped |

The last three look valid on their own. They only show when a reading is compared with the device's earlier ones
(`LAG` per device), or when its clock is compared with the arrival time over days. Doing that in Spark would mean
keeping state for every device forever. The rules will also change as we learn: in dbt we change the rule and
rebuild, while a reading dropped by the stream is gone.

## Arrival time
All topics use `LogAppendTime`, so the Kafka timestamp is when the broker stored the event. It is the only time that no
device can get wrong. An event is accepted if its own time is **at most 5 minutes after and 2 hours before** its
arrival. Both limits can be changed.

- **Upper limit (`future_time`).** Spark's watermark follows the highest event time it has seen. In a test, one clock that
  was three hours fast made Spark drop all normal events after it. So the check comes before the watermark.
- **Lower limit (`too_late`).** Spark drops events behind the watermark without a trace except a counter. We prefer to
  decide that ourselves and keep them. Two hours is enough for the slowest clock (70 minutes behind) on a device that
  was offline for 30 minutes.

The watermark is 2 hours and 15 minutes, 10 minutes more than the two limits together, so Spark itself should never
drop an event for being late. The job logs a warning if it does. At 100 events per second, Spark remembers about
810,000 IDs, kept in RocksDB.

## Quarantine is a table, and silver must read it
Events outside the limits go to `bronze.meter_readings_quarantine`, with the columns of `bronze.meter_readings` and a
reason. Devices that send local time are 1 or 2 hours ahead, so *all* their events end up there, as do those of fast
clocks later in the week. Silver can only flag these devices if it reads both tables.

**Silver must remove duplicates on `event_id` across the union of both tables.** The job removes them only within
`bronze.meter_readings`. An original can arrive just in time while its copy arrives too late, and then each is in a
different table. Two copies that are both too late are both in quarantine.

## Replayed events are kept apart
Replayed events are days or months old. In the live topic they would all be too late. Their registers also do not
continue those of the live devices, which would look like counter resets. So a replay has its own topics, checkpoints
and tables.

Its arrival time is the `sent_at` header, because the broker's time says nothing about a simulated past. Live data must
not do this: there, `sent_at` comes from the device whose clock we are checking.

**A replay is what arrives during its period.** The simulator does not send readings that would arrive after the end,
just as a system watching that period would not have them yet. So every row of a replay has its arrival time in the
period, and `make replay` can make itself repeatable:

1. Empty the replay topics. Offsets keep counting, so none is used twice.
2. Delete the rows that arrived in the period from the three replay tables.
3. Simulate the period.
4. Let Spark read the topic once, with a new checkpoint, and stop. An old checkpoint would carry the watermark of an
   earlier, later replay, and every event would look late.

Each replay starts with estimated registers. Where two replays meet, registers jump, which silver will see as counter
resets. Replay one long period rather than many short ones.

## One application, four queries
Each destination has its own query and checkpoint: three Iceberg tables and the dead-letter topic. Iceberg's streaming
sink stores the number of the batch in the table, so a batch that is repeated after a crash is not written twice. One
query with several destinations could not use it. The price is that Kafka is read four times.

If one query fails, the whole application stops and Docker restarts it.

- **Contract:** the JSON Schema file, checked with `jsonschema-rs`. It handled 175,000 events per second on one core,
  against 8,000 with `jsonschema`, and gave the same answers. Two things a JSON Schema cannot express are checked in
  code: dates that do not exist (31 February) and registers that do not fit in 64 bits.
- **Dead letters** keep the bytes as they were sent, so they can be sent again after a fix. Headers hold the reason and the
  source topic, partition and offset. Kafka keeps them for 30 days.
- **`bronze.meter_readings_rejected`** holds the same events for counting reasons over time. Spark writes it directly
  from the source instead of reading the dead-letter topic. That topic can contain an event twice after a crash; the
  table cannot.
- **Versions:** Spark 4.1.4, because Iceberg 1.12 has no release for Spark 4.2 or later. Spark runs inside one Python
  process (`local[2]`). The official image has Python 3.10, so we install PySpark in our own.

## Proof: exactly once
`tests/integration/test_bronze_exactly_once.py` (part of `make stream-smoke`) sends about 20,000 simulated events, with
extra copies and broken events, to a new topic. Two jobs read it into their own tables. One runs undisturbed. The other is
killed with `SIGKILL`, JVM included, three times while it writes.

After each kill, the test makes Spark repeat a batch that Iceberg has already stored. That is the worst moment for a
crash: between Iceberg's commit and Spark's. If the kill itself came at that moment, nothing needs to be done.
Otherwise the test removes Spark's last commit.

Both jobs must end with exactly the rows that an independent check of every message calls for, without Spark: each
message once in the right table, and each `event_id` once in `meter_readings`. No batch number may appear twice in
the table's snapshots.

The dead-letter topic only gets *at least once*: Spark's Kafka sink cannot know which batches it has sent. The test
checks that every broken event is there, and that repeats can be recognised by their source partition and offset. The
rejected table has each event once.

## Maintenance
A commit every minute leaves many small files, manifests and snapshots. Two Dagster jobs, both on by default:

| Job | When | What |
|---|---|---|
| `compact_streaming` | Hourly, at :20 | Compacts the three live streaming tables |
| `maintain_lakehouse` | Daily, 03:00 UTC | Deletes meter events older than 30 days (ADR 0013), compacts every table, merges manifests, expires snapshots older than 3 days (streaming tables) or 1 day (the others), removes orphan files older than 3 days |

- **Spark runs inside the Dagster run.** PyIceberg cannot compact. Each run starts Spark in its own process and stops it
  at the end, so nothing uses memory between runs. Both jobs took under a minute on our data, with the Dagster
  container at most 1.8 GB. The price is Java and the jars in the Dagster image. A permanent Spark service would keep
  the image small, but use memory all the time.
- **The streaming tables keep their snapshots for 3 days.** After a crash, the streaming job finds its last stored
  batch in the snapshots, and it can only repeat batches whose events are still in Kafka (2 days). With a shorter
  limit, a repeated batch could be written twice. Other tables keep theirs for a day: the meter models rewrite two days
  of events on each run, and the files they replace are then freed the next night (ADR 0013).
- **The daily job uses the `dbt` pool**, so it never commits to a silver table while dbt writes it. It runs before the
  weather loads (06:30). The hourly job only touches tables that no one else writes.
- Compaction also applies the rows that silver rebuilds deleted. Before the first run, Iceberg counted 1.2 million
  records in `silver.weather_forecast_hourly`, which has 239,890 rows. Afterwards each silver table was one file.
- **Orphan files older than 3 days are removed.** A write that fails after uploading its files, such as a streaming
  batch killed mid-commit, leaves files that no snapshot uses. A write in progress has uploaded files that it has not
  committed yet either, so only files older than any write could take are deleted: 3 days.
  Iceberg itself refuses less than 24 hours. Spark has no Hadoop file system for `s3://` here, so the files are
  listed with Iceberg's own S3 client (`prefix_listing`). The first run, on 2026-12-15, found none in any table.

## Measured
On the development laptop (16 cores, Docker Desktop on WSL2), on 2026-12-15, with Spark on 2 cores.

**Latency**, from arrival in Kafka to visible in Iceberg, over the same 12 minutes of live data:

| Trigger | p50 | p95 | p99 |
|---|---|---|---|
| 60 s (default) | 33 s | 60 s | 63 s |
| 10 s | 8 s | 12 s | 13 s |

From the event time it is about 3 seconds more, the simulated network delay. Events that were late on purpose are not
counted. The latency is the wait for the next trigger plus about 3 seconds of work. A 10-second trigger writes six
times as many files and snapshots, so we keep one minute (`TRIGGER_S` changes it).

**Throughput:** a replay of 2,162,777 events was stored in 113 seconds, through all four queries: about 19,000 events per
second, about 190 times the live rate of 100 events per second: 1,000 devices, one reading every 10 seconds. An
earlier version of this ADR said 137. It divided the messages of the first live run by the time it ran, but that run
began with 214,049 messages that had waited 74 minutes in Kafka; minute by minute it also read 100 a second. A batch
is at most 500,000 events, so catching up after a long stop takes little memory.

**Memory:** the container is limited to 3.5 GiB. Spark keeps an ID until the watermark, itself 2 h 15 min behind, passes the
event time plus 2 h 15 min: about 4.5 hours of IDs, so the state grows to about 1.6 million at the live rate before it
levels off. The budget, with what the replay soak below measured once the state had levelled off:

| Part | Limit | Measured |
|---|---|---|
| JVM heap | 1 GiB (`-Xmx`, from `SPARK_MEMORY`) | 215 to 274 MiB after a collection; G1 kept up to 950 MiB committed |
| RocksDB, the state in memory | 200 MB (`boundedMemoryUsage`) | 201 MiB; the rest of the state is on disk, 70 MiB of files |
| Classes and compiled code | 384 MiB of metaspace, 240 MiB of code cache | 367 MiB together |
| Direct buffers | 256 MiB | 3 MiB |
| Thread stacks and the C allocator | 2 malloc pools (`MALLOC_ARENA_MAX`) | the rest of what the JVM holds outside its heap: 1,135 MiB in all |
| Python driver and workers | none | 690 MiB, flat |
| Container | 3.5 GiB | peak 2.49 GiB |

The heap is what can still grow: if it committed its whole 1 GiB, the container would reach about 2.8 GiB. The limit
was 3 GiB until 2026-12-19; it is now 3.5, so that this worst case keeps 0.7 GiB to spare. The soak still requires the
job to stay below 2.7 GiB: the limit is a margin, not more room for the job. The rest levelled off with the state.

The whole stack fits in 8 GB with streaming. During an hourly compaction, which runs Spark inside Dagster, the other
containers peaked at 4.75 GiB together (2026-12-19); with the job's 2.8 GiB that is about 7.6 GiB. A replay while
streaming adds up to another 2.8 GiB, so 11 GB for that. Each minute the job logs these numbers (`memory` lines),
because the container's total alone hides whether the heap or the memory beside it grows. A live run of 2 hours 17
minutes, with 1.1 million IDs, ended at 2.3 GB.

**Correctness of the live run:** every one of the 1,124,256 messages was in exactly one place (readings,
quarantine, rejected, or dropped as a copy), with no event_id twice in the readings. One event_id was in both readings
and quarantine: an on-time original and its copy that came too late, which silver removes (see above).

**Soak test** (`make soak`), on 2026-12-19, live data, stopped after 1 hour 30 minutes instead of the planned 10:

| Criterion | Result | |
|---|---|---|
| Batches finish within the 60 s trigger | p95 3.3 s at most (readings 3.2, quarantine 3.3, rejected 3.1, DLQ 0.9) | pass |
| Lag stays bounded | 0 offsets behind Kafka after every batch | pass |
| No restarts or OOM kills | none | pass |
| Batch runs succeed | the 60-day ENTSO-E re-fetch was due after 3 hours, so it did not run | not tested |
| The state levels off | 541,327 IDs at the end, still growing by about 355,000 an hour | not judged |
| Memory stays below 2.7 GiB and flat | 1.50 GiB at the start, 2.27 GiB at the end, still growing | not judged |

The two not judged need more than the 4.5 hours of IDs the state keeps, so `make soak` reports them as failed.
The stream read 540,178 events, a steady 100 a second: 1,000 devices, one reading every 10 seconds. Of them,
98.70% went to the readings, 0.70% to quarantine and 0.50% to rejected and the dead-letter topic; the 0.10% left
are copies the dedup dropped. No event was dropped as late. At this rate the state should level off at about 1.6
million IDs. The checkpoints stayed between 183 and 313 MiB.

**Replay soak** (`make soak-replay`), on 2026-12-19: 12 hours of event time (2026-12-09, 00:00 to 12:00 UTC), 4,327,371
events in 723 batches of 6,000, one live minute each. Spark read them in 33 minutes. The dedup state follows the event
time, so it filled and levelled off as it would live, in a fraction of the time. The 60-day ENTSO-E re-fetch ran
during it.

| Criterion | Result | |
|---|---|---|
| The state levels off | 1,588,502 IDs at the end, 0.4% change over the last 180 batches (3 hours live) | pass |
| Memory stays below 2.7 GiB and flat | peak 2.49 GiB, the last third no higher than before | pass |
| Batches finish within the 60 s trigger | p95 4.1 s at most (readings 3.1, quarantine 4.1, rejected 4.1, DLQ 2.7) | pass |
| Lag stays bounded | a replay starts with every event waiting | not judged |
| No restarts or OOM kills | none; the replay ended with exit code 0 | pass |
| Batch runs succeed | 30 runs: the re-fetch of 3 × 60 days, an hourly compaction and the hourly checks | pass |

The rates matched the live run: 98.77% readings, 0.63% quarantine, 0.50% rejected. A replay cannot show what
follows the clock rather than the events: credential renewals, Kafka's retention, or RocksDB's maintenance between
batches. The live runs above covered credentials; the others need a live run longer than 4.5 hours.

**Credentials:** the catalog's storage credentials last one hour. Each table's S3 client asked for new ones about every
30 minutes, and writes continued past two expiries without a gap or a restart. At the first renewal Iceberg also logged
`Failed to refresh storage credentials`, from a second, general renewal that finds no address. It changes nothing,
because the per-table renewal is the one in use.

## Topics

| Topic | Partitions | Kept for |
|---|---|---|
| `meter-readings` | 6 | 2 days, at most 512 MB per partition |
| `meter-readings-dlq` | 1 | 30 days, so there is time to fix the cause and send events again |
| `meter-readings-replay` | 6 | 2 days. No size limit, because a replay can be large |
| `meter-readings-replay-dlq` | 1 | 2 days |
