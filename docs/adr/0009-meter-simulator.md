# 0009: The meter and PV simulator

- Status: accepted
- Date: 2026-12-14

## Context
We have no real meters, so a simulator must produce a stream that is worth processing: plausible values that agree
with our other data, and the faults that real devices have.

## Homes and devices
Every home has a smart meter, and 30% also have solar panels with an inverter. A meter measures what the home uses
minus what its panels generate, so the energy of a home always balances. Everything follows from a seed: the same
settings give the same devices, and more devices leave the existing ones unchanged.

The devices are listed in the Iceberg table `reference.devices` (ID, type, site, zone, kWp, install date), so that gold
can join readings to them. `site_id` links the meter and the inverter of a home. The simulator only adds rows: what a
device is follows from its ID, and old events still refer to devices of earlier settings.

## Generation follows the real weather
Silver has the mean radiation per zone and hour. Used directly, every hour would be a step, with no sunrise. So for each
hour we compute how clear the sky was, as the share of the sunlight above the atmosphere that reached the ground, and
apply it to the height of the sun at each second. The mean of the hour stays what the data says.

We checked this against all of 2025. It gives 1,169 kWh per kWp in the North and 1,446 in Sicily, in the usual range for
Italy. Simplification: panels lie flat, so winter output is too low compared with tilted panels.

## Live and replay

| Mode | Event time | Weather |
|---|---|---|
| `live` (default) | Now | Forecast, lead 1 |
| `replay` | A past period, at any speed | Observed (ERA5) |

A replay writes to its own topic, and stops at the end of its period without sending the backlog that would arrive
later. See [ADR 0010](0010-spark-streaming.md).

Live cannot use observed weather, because ERA5 is about six days late. We did not shift old weather to today's dates:
that would break the link with the prices and the load of the same day. Hours without weather get a typical sky, and the
log says so.

**Registers survive a restart.** Live saves them in a file on a volume and, after a stop, adds the energy of the time in
between, as a real meter would. Without this, every restart would look like a counter reset. A replay always starts
from the same estimated registers, so repeating it gives the same events with the same IDs.

## Faults
The share of each can be changed with a `SIM_*` variable.

| Fault | Default | What happens |
|---|---|---|
| Out of order | Always | Every event takes 0 to 5 seconds |
| `late` | 1% of events | The device is offline for 1 to 30 minutes, then sends its backlog |
| `very_late` | 0.05% of events | 2 to 6 hours late, to test the watermark |
| `duplicate` | 0.1% of events | Sent twice with the same `event_id` |
| `bad_json`, `bad_missing_field`, `bad_type`, `bad_value`, `bad_zone` | 0.5% of events together | Breaks the contract |
| `counter_reset` | 1 in a million events, about 9 a day | The registers start again at 0 |
| `clock_drift` | 1% of devices | The clock gains or loses 30 to 600 seconds a day, and is set right every Monday |
| `local_time` | 0.5% of devices | Sends Italian time but calls it UTC, so 1 or 2 hours ahead |

Only the `bad_*` faults break the contract. The last three look valid, so a schema cannot catch them. The Spark job
needs its own rules, and must not let a clock that runs ahead push its watermark forward.

Every event has a Kafka header `sent_at`, in simulated time. Comparing it with `event_time` reveals wrong clocks, also
in a replay, where Kafka's own timestamps say nothing. A second header, `simulated_faults`, lists what was done to the
event. It is for tests and measurements only: a consumer that used it would be cheating.

## Measured
On the development laptop, on 2026-12-14:

- Default settings: about 100 events per second, 249 bytes each, 2% of a CPU core and 450 MB of memory.
- Replay without a speed limit: 16,600 events per second, with one Python process as the bottleneck. 781,000 events took
  50 MB in Kafka after compression.
