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

### Pages from a written spec
[docs/dashboard-spec.md](../dashboard-spec.md) says, for each page, who it is for, the questions it answers, its
KPIs, its charts and why each chart type, and what the reader should conclude. The pages are an Overview (Italy
today and tomorrow), Market, Renewables vs weather and Meter fleet. They live in `views/`, not `pages/`: Streamlit
builds a second navigation from a folder of that name.

### Aggregates only, read-only
The pages read gold, the weather silver tables and the meter aggregates (`meter_energy_15min`, `meter_clock_daily`
and `meter_rejected_daily`, a daily count of rejected events that outlives the 30 days of bronze), never event-level
tables. DuckDB aggregates; each chart is resampled to at most about 5,000 points (3-hourly, 6-hourly or daily steps
in Rome time for long periods), and scatter plots draw a fixed sample of 5,000 hours while their medians use every
hour. DuckDB attaches the catalog read-only, with `memory_limit` 512 MB and 2 threads. Results are cached for five
minutes, so moving between pages and filters does not read Iceberg again. The SQL is in one module, with values as
parameters; a test runs it on a DuckDB file with the same tables.

### Rome time, and how fresh the data is
Charts show Rome time, from gold's `ts_local`, or converted from `ts_utc` for the meter tables; the tooltip gives UTC.
On the day the clocks go back, the hour from 02:00 to 03:00 appears twice on the axis. Each page starts with how far
each of its measures goes, for example prices and load, which differ by a day because prices are known a day ahead.
Clock statuses are per UTC day, as `meter_clock_daily` has them.

### One design system
`theme.py` holds every color and format. Each zone has a fixed slot of a validated categorical palette, north to
south, so that a zone keeps its color whatever is selected. Each fuel has its own color, stacked in an order chosen
with the palette validator so that neighbours in the stack stay apart with colour-blindness. Status colors are only
for alarms; clock verdicts are categories (blue, orange, brown, grey, each labelled), not red and green. The palette was validated on white, so the dashboard uses the light theme only. Colour is never the only
cue: legends, tooltips that name the series, and a table of the numbers under every chart. No chart has two y-axes;
two measures get two panels on one time axis.

### Estimates that say so
Italy's price is the zones' price weighted by their actual load. Load is known only the day after, so for today and
tomorrow the weights are each zone's load at the same hour a week earlier, and the Overview card says so.

### Healthy when stopped on purpose
Pipeline health comes from Dagster's GraphQL API: failing asset checks and failed runs. A check's last result stays
"failed" after its schedule stops, so a stack whose stream was stopped with `make stream-down` would look broken
forever. The dashboard counts a failed check as paused, not failing, when every job that runs it has only stopped
schedules: `make stream-down` stops the stream checks' and meter models' schedules, so their checks are paused, and
the late meter data is expected rather than a warning.

### Only charts the data supports
Below a minimum, a chart says how much data is missing instead of drawing a misleading line: the meters' daily
profile needs 24 h of readings, daily charts a full day.

### Its own container
`make dashboard` starts it on `127.0.0.1:8501`, with no authentication, and without Streamlit's Deploy button. The
image is a small stage on the shared Python base, without Java. Its launcher (`serve.py`) opens the catalog
connection, imports the heavy modules and caches the Overview's queries while the server starts, so the first visitor
does not wait for them.

## Measured
On the real lakehouse, in the container, with `streamlit.testing` (times include its overhead):

| Page | Uncached data | Cached |
|---|---|---|
| Overview | 0.88 s | 0.46 s |
| Market | 0.71 s | 0.56 s |
| Renewables vs weather | 0.69 s | 0.57 s |
| Meter fleet | 1.20 s | 0.85 s |

In a headless browser on the Compose network, after a restart: the first visit shows the Overview's cards after
0.5 s and has drawn its charts after 1.8 s (2.2 to 3.0 s before the launcher warmed the caches); a later visit
draws them after 1.6 s, most of it Plotly drawing in the browser. Moving between pages takes 0.2 to 1.0 s. The
container uses about 330 MiB once the launcher has warmed it (70 MiB before)
and peaked at 378 MiB while every page was screenshot at two sizes; it is capped at 768 MB, DuckDB's
512 MB and Streamlit.

## Consequences
- With the stream, the worst case is 8.0 GB without the dashboard: the stream at its worst (2.8 GB), the rest of the
  stack (3.45 GB) and a meter build (1.75 GB) (ADR 0013). The dashboard adds up to 0.4 GB, so the README asks for
  10 GB of Docker memory to stream with the dashboard open.
- A public dashboard needs either ENTSO-E's agreement or charts with no ENTSO-E values.
