# Dashboard specification

The local Streamlit dashboard (ADR 0014) on `127.0.0.1:8501`. This page says what each page is for and how it is built;
the code follows it. Pages: Overview, Market, Renewables vs weather, Meter fleet. Operations comes next, to the same
standard.

## What the data allows
These facts shape the pages, so they come first.

| Source | Fetched | Normally reaches | So the dashboard |
|---|---|---|---|
| Day-ahead prices | Daily, 15:30 UTC (published about 14:00) | Tomorrow, from 15:30 UTC; today before | Shows tomorrow's prices as soon as they exist |
| Actual load, generation per type | Daily, 06:00 and 06:15 UTC, for days up to yesterday | The end of yesterday (UTC) | Calls the latest complete day by its date, never "today" |
| Observed weather (ERA5) | Daily, 06:30 UTC | About 6 days ago: ERA5 is published late (ADR 0005) | Labels the gap, and shows forecasts for it in another style |
| Weather forecast, 1 day ahead | Daily, 06:45 UTC | Tomorrow | Fills the ERA5 gap, dashed |
| Meter aggregates | Every 6 hours at :25 while streaming (ADR 0013) | Within about 7 hours | Says when the stream or its build is not running |
| Dagster runs and checks | Live, GraphQL | Now | Pipeline health |

- Load-weighted prices need load. For days without actual load (today, tomorrow), each zone's load at the same hour a
  week earlier weighs its price, and the card says so. This is a proxy, not the PUN Index GME (ADR 0011).
- The dashboard reads gold, the 15-minute and daily silver aggregates, and one new daily aggregate of rejected meter
  events (`silver.meter_rejected_daily`), so that the reject share outlives the 30 days of bronze. It never reads
  event-level tables.

## Global rules

### Filters
In the sidebar, kept across pages in the session:
- **Period:** last 7 days (default), last 30 days, or custom. Presets end tomorrow (Rome), so they include tomorrow's
  prices; sources that end earlier simply end earlier.
- **Zones:** an "All zones" toggle, on by default; off, a compact selector of zones.

The Overview hides the filters: it is always Italy, around today. A page whose chart needs one zone (a heatmap, a
weather curve) has its own, narrow zone selector, offering the zones of the sidebar.

### Design system
One theme module, used by every chart:
- **Zones** are named as people say them (North, Centre-North, Centre-South, South, Calabria, Sicily, Sardinia); the
  IT_* codes appear only in tables and tooltips.
- **Zones**, north to south, each a fixed slot of the validated categorical palette: IT_NORTH blue, IT_CENTRE_NORTH
  orange, IT_CENTRE_SOUTH aqua, IT_SOUTH yellow, IT_CALABRIA magenta, IT_SICILY green, IT_SARDINIA violet. Italy as a
  whole is dark grey. A zone keeps its color whatever is selected.
- **Fuels**, stacked bottom to top: gas grey, coal/oil/other brown, geothermal orange, storage output violet,
  bioenergy and waste green, hydro blue, wind teal, solar amber. The order was chosen with the palette validator so
  that every pair of neighbours in the stack is told apart with colour-blindness. The twelve fuel groups of
  `reference/production_types.csv` fold into these eight.
- **Status** colors (ok, warning, serious, critical) only for alarms, never for series. Clock verdicts are
  categories, not alarms: OK blue, fixed offset orange, drifting brown, local time grey, each labelled.
- **Now:** a dotted "now" line on every time chart that reaches into tomorrow.
- **Magnitude** (the price heatmap): one blue ramp, light to dark.
- **Forecasts:** the same hue as the observation, dashed and lighter.
- Color is never alone: legends, tooltips that name the series, and a table under every chart. The light theme only:
  the palette is validated on white.

Formats: EUR/MWh with one decimal; MW and kW with thousands separators; GW, GWh and MWh with one decimal; shares in
% with one decimal, their changes in percentage points (pp). Axes and the "data up to" lines are in Rome time; every
tooltip also gives UTC.

Every chart has a title, a one-line caption on how to read it, axis titles with units, and tooltips with units. No
gridlines beyond a light horizontal grid, no 3D, no dual y-axes: two measures get two panels sharing the time axis.

Layout: wide mode; KPI cards first, then the main chart, then details; at most two charts per row.

### Cards
A KPI card shows its value, the change against the previous period (an arrow and the signed change, in words, so not
color alone), and a sparkline of the last 14 days. Each card names its period, for example "20 Dec (latest complete
day)". Cards of a row have one height. A card leaves out the change when there is nothing to compare with, and the
sparkline when it has fewer than 5 points; with no value, it says why and what to do instead of showing a dash.

### States
- A spinner while queries run.
- An empty state that says why and what to do, for example "No meter data in this period: start the stream with
  `make stream`".
- An error box with the message if a query fails, while the rest of the page still renders.
- A freshness banner when a source is older than the table above allows, naming the source, how far it goes, and the
  likely cause.

### Performance
- DuckDB aggregates; Python only shapes the result.
- At most about 5,000 points per chart. Longer periods are resampled to 3 hours, 6 hours or days (in Rome time),
  and scatter plots take a fixed random sample of 5,000 hours, while their medians use every hour.
- Results are cached for 5 minutes. Target: every page under 2 s once its data is cached, and the first load as
  fast as Iceberg allows. Measured and reported in [ADR 0014](adr/0014-local-dashboard.md).

## 0. Overview
**For:** anyone opening the dashboard, a trader or analyst who wants the state of Italy in ten seconds, or the
engineer checking that the platform works.

**Questions:**
1. What will power cost in Italy tomorrow, against today?
2. How green and how tight was the system on the latest complete day?
3. Can I trust what I see: is the data fresh and the pipeline healthy?

**KPIs** (cards, in this order):

| Card | Value | Change against | Sparkline |
|---|---|---|---|
| Tomorrow's price | Italy's daily mean price proxy for tomorrow, EUR/MWh; today's until tomorrow's is published | Today | Daily mean, 14 days and tomorrow |
| Renewable share | Share of Italy's generation, latest complete day | The day before, in pp | Daily share |
| Residual load peak | Highest hourly load minus wind and solar, latest complete day, GW | The day before | Daily peak |
| Fleet energy today | Net import of the simulated meters so far today (Rome), MWh | Yesterday's same hours | Daily net import |
| Data freshness | Sources on time, for example "5 of 6" | The late source, in words (no history is kept, so no sparkline) | None |
| Pipeline health | Failing asset checks | Failed runs, last 24 h against the 24 h before | Failed runs per day |

**Charts:**
1. *Italy's price, yesterday to tomorrow* (main, full width): a line of the hourly price proxy, with a band from
   the cheapest to the dearest zone. A line, because it is one measure over time; the band shows at a glance when
   zones split, without seven lines.
2. *Tomorrow against today, per zone* (left): a dot plot, two dots per zone joined by a line. Dots, because the
   question is a comparison of two values per category; bars would make the zero baseline matter, which it does not
   here.
3. *Generation mix, latest complete day* (right): a stacked area of the hourly fuels. Part-to-whole over time, so
   the total, the generation, is the top edge.

**Conclusion:** whether tomorrow is dearer than today and where, how much of yesterday's demand renewables covered, and
whether the numbers are fresh enough to act on.

## 1. Market
**For:** an analyst or trader studying how prices formed over a period, and why.

**Questions:**
1. When in the day are prices high, and how does that pattern move from day to day?
2. When and how far do the zones split, a sign of congestion between them?
3. How do the mix and the renewable share relate to price: does more renewable output lower it?

**KPIs** (selected zones and period, each against the previous period of the same length): mean load-weighted price
(EUR/MWh), dearest hour (EUR/MWh), share of hours with a zonal spread of at least 5 EUR/MWh, mean renewable share.

**Charts:**
1. *Price by hour of day and date* (main): a heatmap for one zone or Italy, hours down, days across, one blue ramp. A
   heatmap, because it shows two time scales at once, the daily shape and its drift, which a line folds into one.
   Beyond 200 days a column is a week.
2. *Zonal spread* (full width): the dearest minus the cheapest zone per hour, as an area, with which zones they were
   in the tooltip. Zero when the market is coupled, so the spikes are the congestion. Needs two zones or more.
3. *Generation mix* (left): a stacked area of the fuels of the selected zones, in MW. Part-to-whole over time.
4. *Price against renewable share* (right): one dot per hour, with the median price of each 5 pp band of the share
   as a line, and its middle half as a band. A scatter, because the relation is the question; the median line makes
   the trend readable through the cloud, and robust to the few extreme hours.
5. *Residual load and price* (full width): two panels sharing the time axis, residual load (GW) above and price
   (EUR/MWh) below. Not two y-axes on one chart, whose scales could be chosen to show any correlation.

**Conclusion:** the hours and days that set the price level, when the zones decoupled, and how strongly price falls as
the renewable share rises (the merit-order effect).

## 2. Renewables vs weather
**For:** an analyst modelling or forecasting wind and solar output.

**Questions:**
1. How does a zone's wind and solar output respond to wind speed and radiation: the shape of its power curve?
2. Over time, where do output and weather move together, and where do they part (curtailment, outages, a data issue)?
3. How far does the observed weather go, and what covers the gap?

**KPIs** (selected zones, period, against the previous period): wind generation (GWh), solar generation (GWh), wind
and solar share of generation, and the last observed weather hour with how far behind it is.

**Charts** (one zone, chosen on the page):
1. *Wind against wind speed at 100 m* (left) and 2. *Solar against radiation* (right): a dot per observed hour, with
   the median output per bin (0.5 m/s, 50 W/m²) and its middle half. The capacity-style scatter shows the power curve
   and its spread; the median makes the curve readable.
3. *Output and weather over time* (full width), wind or solar: two panels sharing the time axis, output (MW) above,
   the weather variable below. Observed weather solid; for the hours after ERA5 ends, the forecast issued the day
   before, dashed. When ERA5 ends inside the period, a "Last ERA5 observation" line marks it and the forecast hours
   are shaded; when it ends before the period, the caption says all of it is forecast. Forecast hours are not in the
   scatters, which take the last 30 days observed when the period has none. The zone defaults to South, windier than
   the North.

**Conclusion:** the wind speeds and radiation at which output saturates, how tight the relation is, and whether recent
output fits the forecast weather.

## 3. Meter fleet
**For:** the engineer running the simulated meter platform, and anyone looking at household load.

**Questions:**
1. Is the fleet reporting, and how clean are its data (clocks, quarantine, rejects, counter resets)?
2. How much energy do the homes import and export, and when in the day?

**KPIs** (selected zones, period, against the previous period): devices reporting (latest day), net import today so
far (MWh), export share (export over import), share of readings with a corrected clock.

**Charts:**
1. *Average daily profile of net load* (main, left): the mean net import per hour of the day (Rome), in kW across
   the fleet, with the band of the 10th to 90th percentile over the days. A line over the hour of day, because the
   question is the daily shape, not the dates.
2. *Clock status per day* (right): stacked bars of devices per verdict and full UTC day, in the clock colors. A
   stack, because the parts add up to the devices reporting.
3. *Import and export* (full width): import above zero and export below, per quarter-hour (resampled for long
   periods), as mean power in kW, so that steps of any length compare. Mirrored areas, because the two flows have one
   unit and opposite directions.
4. *Data quality* (left: shares, right: counts): per day, the share of readings that came from quarantine, the share
   of events rejected by the contract, and the share corrected for clocks, as lines; counter resets as bars. Shares
   and counts have different units, so two charts.

**Minimum data:** below it, a chart says what is missing ("Not enough data yet: 4 h of the 24 h needed") instead of
drawing a misleading line: the daily profile needs 24 h of readings, clock status and the daily charts a full day,
import and export an hour.

**Stopped on purpose:** after `make stream-down` the page says the stream is stopped and its checks paused, rather than
warning that meter data is late; the Overview counts it as on time.

**Conclusion:** whether the fleet and its pipeline are healthy, and the shape of household demand and solar export.
