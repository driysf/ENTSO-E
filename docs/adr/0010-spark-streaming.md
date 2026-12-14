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

## Topics

| Topic | Partitions | Kept for |
|---|---|---|
| `meter-readings` | 6 | 2 days, at most 512 MB per partition |
| `meter-readings-dlq` | 1 | 30 days, so there is time to fix the cause and send events again |
| `meter-readings-replay` | 6 | 2 days. No size limit, because a replay can be large |
| `meter-readings-replay-dlq` | 1 | 2 days |
