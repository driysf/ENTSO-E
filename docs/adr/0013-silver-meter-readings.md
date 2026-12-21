# 0013: Silver meter readings

- Status: accepted
- Date: 2026-12-21

## Context
Bronze holds what the meters and inverters sent (ADR 0010): about 8.6 million events a day from 1,000 devices, some
of them copies, late, or stamped by a wrong clock, in two tables (on time and quarantine). Silver must turn them into
energy that gold can set beside ENTSO-E's zones, without hiding what it changed.

## Decisions

### Three models
| Model | Grain | Kept |
|---|---|---|
| `silver.meter_clock_daily` | Device and UTC day of arrival | For good |
| `silver.meter_readings` | Event | 30 days |
| `silver.meter_energy_15min` | Zone, device type and UTC quarter-hour | For good |

`meter_clock_daily` comes first, from bronze, and `meter_readings` corrects times with it. The replay tables are not
read.

### Each event once, the first to arrive
The stream job already keeps each `event_id` once in `bronze.meter_readings`, so only quarantined copies remain: next
to an on-time original, or both copies late. Copies within quarantine keep the first to arrive; a copy in both tables is
found by a join built on quarantine, the small side, and the earlier arrival stays. A `row_number()` over all 26 million
events of a run cost more memory than everything else together.

### Energy from the registers, never negative
A reading's delta is its register minus the device's previous reading, by corrected time. A register that goes down is
a counter reset: `counter_reset` is set and the delta is the new value, the energy counted since the reset. The
device's first reading has no delta (`first_reading`). The `meter_registers_reconcile` test checks, per device and day,
that the deltas add up to how far each register moved since the day before, except on days with a reset.

### Clocks, by device and day of arrival
The offset of an event is its time minus its arrival. Per device and UTC day of arrival, `meter_clock_daily` keeps the
median offset and the median arrival, and how far the median moved per day since the device's previous day:

| `clock_status` | When |
|---|---|
| `local_time` | The median is within 60 s of Rome's offset that day (1 or 2 hours): Rome's time sent as UTC |
| `ok` | Within 60 s of 0 (transport makes it about -2 s) |
| `drifting` | Off by more, and moved more than 20 s since the previous day |
| `offset` | Off by more, but not moving, or no previous day to compare with |

Late events are 1% of a device's day, so they barely move a median. A device is flagged, never dropped.

The medians come from histograms: offsets in buckets of 0.1 s, arrivals in buckets of a minute, each bucket holding
the mean of its values. An exact median keeps every value in memory, and DuckDB cannot spill that; these aggregates
can. The medians are exact to the bucket, and exact where a bucket holds one value.

### Corrections that show
Each reading keeps `event_time_raw`, the correction in seconds (`clock_correction_s`) and how it was made
(`correction_method`):

- **`local_time`**: exactly 1 or 2 hours, the offset for which the corrected time falls when Rome is that far ahead.
  In the hour that repeats each autumn both fit, and the arrival decides. A time that Rome skips in spring fits
  neither; it gets the day's median.
- **`median_offset`** (`drifting` and `offset`): each day of the device gives a point, its median offset at its median
  arrival, and straight lines join the points and go on past the first and the last. One median per day would make
  corrected times jump at midnight, which would put readings out of order and fake counter resets. A steady drift is
  undone exactly.
- **`none`**: clocks within 60 s are left alone.

On 2026-12-19's live stream, 991 devices were `ok`, 4 sent local time and 6 were off by more than a minute
(`offset`, on their first day). The end-to-end test puts every corrected time within 3 s of the truth, 2 of them
transport.

### Quarter-hours per zone and device type
`meter_energy_15min` adds up import, export, net (import minus export) and generation per zone, device type and UTC
quarter-hour of the corrected time, with the number of devices and readings, and of resets, corrected and
quarantined readings. A reading's energy counts in the quarter-hour of the reading: what a 10-second interval spans
across a boundary is not split.

### Two days per run, no more
The meter models recompute yesterday and today (`meter_lookback_days: 1`), reading the day before for each device's
previous reading. That covers events up to 6 hours late, and Kafka keeps only 2 days. The 14-day lookback of the other
models would read 120 million events. A first run or a rebuild covers the lookback too; older days are built by naming
them. `meter_clock_daily` reaches a day further on each side (`extend_window_days`): the readings need the clocks of
the day before theirs, and of the day after for events that arrived late.

### Measured, then limited
Measured on two days of replayed events (2026-12-08 and 09, 25.7 million read), in the Dagster container:

| Version | Run | Time | dbt process | Spilled |
|---|---|---|---|---|
| First, DuckDB at 8 GB | 2 days | 168 s (readings) | 8.2 GB | |
| First, DuckDB at 1.5 GB | 2 days | out of memory after 245 s | 2.0 GB | 31.6 GB |
| Final, DuckDB at 1 GB | 2 days, first build | 113 s | 1.7 GB | 2.2 GB |
| Final, DuckDB at 1 GB | 2 days, rebuild | 143-173 s | 2.2-2.4 GB | 3.6-4.3 GB |
| Final, DuckDB at 1 GB | 1 day, rebuild | 90-144 s | 1.7-1.8 GB | 1.7-2.1 GB |

Below 1 GB the clock model runs out of memory. Rebuilds take more than DuckDB's limit: deleting the rows that a run
replaces, and reading the delete files that earlier runs left, uses memory that DuckDB does not count. Three earlier
rebuilds of the same day took a run from 1.7 to 1.8 GB.

With the stream at its worst (2.8 GB, ADR 0010) and the rest of the stack at 3.45 GB outside compaction, dbt has about
1.75 GB in the 8 GB budget. So the Iceberg profile sets `memory_limit: 1GB` and `threads: 2` (1 thread used about as
much memory and took a third longer), `preserve_insertion_order: false`, and a temporary directory under `/tmp` for spilling.

### Every 6 hours, a day per run
At :25 every 6 hours, a schedule builds yesterday, then today, as two runs that the `dbt` pool runs one at a time.
Hourly would have fitted in time, but not on disk: each run rewrites its days, about 0.5 GB of files a day, and the
replaced files stay until their snapshots expire. Hourly, that is up to 24 GB a day; every 6 hours, 4 GB. Silver
meter data is then up to 6 hours old, while ENTSO-E's actual load and generation arrive the next morning anyway.

At :40, a job compacts `silver.meter_readings` (Spark, 25 s, 1.5 GB). Its replaced rows are otherwise left as delete
files, which each run reads until the nightly maintenance. The tables other than the streaming ones now keep a day of
snapshots instead of 3, so the replaced files go the next night (ADR 0010).

The stream writes bronze outside Dagster, so no update starts the meter models. `make stream` starts these schedules
and the stream checks; `make stream-down` and `make down` stop them.

### 30 days of events, the rest for good
The nightly maintenance first deletes events older than 30 whole days from `bronze.meter_readings`, its quarantine
and rejected tables (whole day partitions, without rewriting a file) and from `silver.meter_readings`, then compacts
and expires snapshots as before. `meter_clock_daily` and `meter_energy_15min` stay. The meter models never rebuild a
day whose events are gone (`events_kept_days`): their window starts no earlier than the second-oldest kept day, whose
readings still have the day before.

Disk, once compacted: about 38 bytes per event in bronze and as much in `silver.meter_readings` (DuckDB writes 61
before compaction), so about 0.33 GB a day each, 20 GB for 31 days. Replaced files take up to about 10 GB more until
they expire, and a run spills up to 2 GB while it runs. The quarter-hours and clock days are a few MB a month.

## Consequences
- Silver meter data is up to 6 hours behind the stream, and a day's numbers can still change until the day after it
  ends, as late events and the next day's clock come in.
- A device whose clock runs off within 60 s is not corrected. Readings near midnight of a drifting device's first or
  last day follow the nearest line, not a measured median.
- The memory budget is tight: 1.7-1.8 GB measured against 1.75 GB, with the stream at its worst. Two days in one run,
  or more devices, would not fit.
- Running the stream needs about 45 GB of disk after a month, not 15.
- dbt unit tests do not see a model's own config, so the window extension and the retention limit are tested on the
  whole project instead.
