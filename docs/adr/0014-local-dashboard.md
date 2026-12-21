# 0014: A local Streamlit dashboard

- Status: accepted
- Date: 2026-12-21

## Context
Phase 4 asks for a dashboard and for the tool to be chosen in an ADR. ENTSO-E's prices, load and generation may not be
republished without the owners' agreement (ADR 0004), so for now it is local only: a view of what the lakehouse holds,
on this machine.

## Decisions

### Streamlit, with Plotly charts
Streamlit pages are plain Python, so the dashboard is tested like the rest of the code, with `streamlit.testing`. Plotly
gives hover and zoom without a JavaScript build. Grafana would need a DuckDB or Iceberg data source plugin and keeps
its dashboards as JSON; Evidence would need Node and a build step for each change.

### Aggregates only, read-only
The pages read `gold.zone_hourly`, `silver.meter_energy_15min` and `silver.meter_clock_daily`, never event-level
tables. DuckDB attaches the catalog read-only, with `memory_limit` 512 MB and 2 threads. Results are cached for five
minutes, so moving between pages and filters does not read Iceberg again. The SQL is in one module, with values as
parameters; a test runs it on a DuckDB file with the same tables.

### Rome time, and how fresh the data is
Charts show Rome time, from gold's `ts_local`, or converted from `ts_utc` for the meter tables; the tooltip gives UTC.
On the day the clocks go back, the hour from 02:00 to 03:00 appears twice on the axis. Each page starts with how far
each of its measures goes, for example prices and load, which differ by a day because prices are known a day ahead.
Clock statuses are per UTC day, as `meter_clock_daily` has them.

### Colors
The chart colors are a validated reference palette: a fixed slot per zone in alphabetical order, so that a zone keeps
its color whatever is selected, and separate status colors for the clock states. They were validated on a white
surface, so the dashboard uses Streamlit's light theme only. Every chart has its numbers in a table beneath it.

### Its own container
`make dashboard` starts it on `127.0.0.1:8501`, with no authentication. The image is a small stage on the shared
Python base, without Java.

## Measured
On the real lakehouse, the container uses about 70 MiB idle and peaked at 217 MiB with every page running, including a
whole year of hourly prices. The container is capped at 768 MB: DuckDB's 512 MB and Streamlit.

## Consequences
- Running with the stream, the dashboard does not fit the worst case of the 8 GB budget: the stream at its worst
  (2.8 GB), the rest of the stack (3.45 GB) and a meter build (1.75 GB) already take it to 8.0 GB (ADR 0013), and the
  dashboard adds 0.07-0.22 GB. Outside meter builds, which take two or three minutes every 6 hours, there is room.
- A public dashboard needs either ENTSO-E's agreement or charts with no ENTSO-E values.
