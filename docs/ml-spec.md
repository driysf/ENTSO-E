# Day-ahead price forecast: specification

Phase 4a (ADR 0015). This page says what the model forecasts, from what, and how it is judged; the code in `ml/`
follows it. The forecasts are derived from ENTSO-E data, so they stay local: the README reports skill against the
baselines (ratios), never prices.

## The task
- **Target:** the day-ahead price of each of the seven Italian zones (IT_NORTH, IT_CENTRE_NORTH, IT_CENTRE_SOUTH,
  IT_SOUTH, IT_CALABRIA, IT_SICILY, IT_SARDINIA), for every hour of the delivery day D, in EUR/MWh. Since the move to
  15-minute products on 1 October 2025 an hour's price is the mean of its four quarter-hours, as `gold.zone_hourly`
  has it (ADR 0011).
- **Delivery day:** the Rome calendar day, so 24 hours, 23 on the last Sunday of March and 25 on the last Sunday of
  October. Hours are identified by their UTC start, so the repeated hour of October is two rows.
- **Issue time:** D-1 at 10:00 Rome time (08:00 UTC in summer, 09:00 in winter), two hours before the SDAC auction
  for D closes at noon. A forecast is useful only if it exists before the bids are due.

**Every feature must be available at the issue time.** The rule drives the design: features are built by an
"as-of" builder that, for an issue time, sees only the rows published before it.

## When each source becomes available
The rules model when this pipeline has the data, which is never earlier than when the source publishes it. They are
constants in `eurogrid_ml.availability`, and the feature builder filters on them.

| Source (`gold`/`silver` table) | One row is | Available from | Why | Latest usable at the issue time |
|---|---|---|---|---|
| Day-ahead prices (`zone_hourly`) | an hour of Rome day X | X-1, 16:00 UTC | Published at about 14:00 UTC; fetched at 15:30 UTC | All of D-1 |
| Actual load, generation (`zone_hourly`) | an hour of UTC day X | X+1, 07:00 UTC | Fetched at 06:00 and 06:15 UTC for the UTC day before | All of D-2 (Rome), and the hour or two of D-1 that fall in UTC day D-2 |
| Weather forecast, lead 2 (`weather_forecast_hourly`) | an hour of UTC day X | X-1, 07:00 UTC | The run of two days before the hour; fetched at 06:45 UTC for up to tomorrow | All of D |
| TSO day-ahead load forecast (`load_forecast_hourly`), challenger only | an hour of Rome day X | When it arrived, if before X began; otherwise (the backfilled history) X-1 at the issue time | Due by 10:00 CET on X-1; fetched every half hour until it is in, keeping the first arrival (ADR 0016) | All of D, if it arrived by then |
| Observed weather, ERA5 | | about 6 days late | (ADR 0005) | Not used: forecasts only |

Rome day D-2 ends by 22:00 UTC of D-2, so it is in the UTC day that arrives at 07:00 UTC on D-1: an hour before the
summer issue time, two in winter. Lead-1 forecasts are never used: for the hours after noon they were issued after
the auction closed (ADR 0005).

## Features
One row per zone and delivery hour. "Same hour" means the same Rome clock hour. When D-k has no such hour (the
23-hour day), the hour before stands in; on the 25-hour day both copies of the repeated hour take the same value.

| Group | Feature | Notes |
|---|---|---|
| Identity | `zone` | Categorical: one model for all zones |
| Calendar | `hour` (0-23, Rome), `weekday` (0 = Monday), `month`, `holiday` | Italian national holidays, computed in code (Easter included; 4 October from 2026) |
| Lagged prices | `price_d1`, `price_d2`, `price_d7` | Same hour on D-1, D-2, D-7 |
| | `price_mean_7d` | Mean of all hours of D-7 to D-1 |
| Weather, lead 2 | `wind_speed_100m`, `wind_speed_100m_cubed`, `radiation`, `temperature` | The zone's forecast for the hour (ADR 0007: mean over the zone's points; the cube is the mean of cubes, as power follows it) |
| Lagged actuals | `load_d2`, `load_d7`, `renewable_share_d2`, `renewable_share_d7` | Same hour on D-2 and D-7; actual load arrives a day late |
| Kind of lag day | `d1_is_holiday`, `d7_is_holiday` | D-1 and D-7 are a holiday or a Sunday: their prices are then not those of a working day |
| Load forecast (challenger) | `load_forecast`, `italy_load_forecast` | The TSO's forecast for the zone's hour, and the sum of the seven zones (missing unless all seven are in) |
| National weather, lead 2 | `italy_wind_speed_100m`, `italy_radiation` | The mean of the seven zones' forecasts for the hour, on every zone's row: the zones are coupled |

A feature that the data does not have (a gap, or D-7 in the first week) is missing, not filled: LightGBM handles
missing values. The target is never filled.

## Baselines
- **Yesterday:** the price of the same hour on D-1 (`price_d1`).
- **Last week:** the price of the same hour on D-7 (`price_d7`).

Both are as-of: they are features, so they obey the same rules. They are the bar: a model that does not beat the
naive forecasts is not worth running.

## Target variants
The model forecasts either the price itself (`raw`), or its difference from an anchor that is added back: the
7-day mean (`vs_mean_7d`) or yesterday's price at the same hour (`vs_d1`). Trees cannot forecast a level outside
the prices they were trained on; the change from an anchor they may have seen. Without its anchor (a gap in the
prices) a residual variant has no forecast. Each target is tried with the first backtest's features and with all of
the above; the validation window chooses (ADR 0015).

## Model
One LightGBM regressor for all zones, with the zone as a categorical feature. The zones are coupled (most hours,
several share a price), so a shared model learns the common shape from seven times the data and the zone splits
learn the differences. The objective is L1, because MAE is the headline metric and an L2 fit would chase price
spikes. Hyperparameters are fixed in code, chosen before the backtest and not tuned on test months.

## Validation: walk-forward, month by month
- **Test months:** the validation window (December 2025 to August 2026), or once, the holdout (September to
  November 2026).
- **For each test month M:** train on every delivery day before M (an expanding window), then forecast every day of
  M. The model is retrained each month. On the first issue time of M (the last day before M, at 10:00), the prices
  of every training day are already published, so this is what the daily job could have done.
- **Model selection:** variants are compared on the validation window only (December 2025 to August 2026). The
  chosen one is then run once on the holdout (September to November 2026), and the holdout is reported as it is.
  ADR 0015 has the rule and the variants.
- **No random splits, no shuffling:** hours of one day share their weather and their prices, so a random split would
  leak them between training and test.

## Metrics
- **MAE** and **RMSE**, in EUR/MWh, over every zone and hour of the test months, for the model and both baselines.
- **Skill** against a baseline: `1 - MAE_model / MAE_baseline`. Above 0 the model beats the baseline; 0.2 means 20 %
  less error.
- The **bias** of the model, the mean of forecast minus price: below 0 it forecasts too low.
- Broken down by zone, by Rome hour of day, by weekday and by test month, and on the hard hours: holidays, hours at
  zero price (at most 1 EUR/MWh) and big moves (the price moved more than 30 EUR/MWh from the same hour of D-1),
  with each one's share of the model's total error.
- **No MAPE:** prices can be 0 (and are, in sunny spring hours), so percentage errors are undefined or explode.

## Tracking
Every backtest is one MLflow run, with one nested run per test month: the parameters, the training window and row
counts, the metrics, the feature importance (gain) and the model. MLflow keeps runs in SQLite and artifacts in the
SeaweedFS bucket `mlflow`; its UI is an on-demand container (`make mlflow`), not part of `make up` (ADR 0015).

## In production
- **Daily forecast** (`gold.price_forecast`): a Dagster schedule at 10:00 in the `Europe/Rome` timezone, so the issue
  time follows the clock changes, forecasts tomorrow with the champion model. One partition per delivery day, replaced
  on rerun. Every row has the zone, the hour (UTC start), the delivery day, the issue time, the model version, the
  forecast, both baselines and when it was made: a forecast made after its issue time (a late run, a backfill) uses
  the same as-of inputs, but is not a live forecast. A model never forecasts a day it was trained on.
- **Evaluation** (`gold.price_forecast_evaluation`): re-run when the forecast or the day's prices change, and written
  once every hour of the day has its price. Its check warns when the skill against last week over the last 14
  evaluated days is below 0 (from 7 days on). The skill against yesterday is reported in the check but does not warn:
  on weekdays it hovers around 0.
- **Monthly retraining** (`ml/price_model`, the 1st at 06:00 Rome): judged on the month just ended, M. The candidate is
  the chosen variant trained on every day before M, as the backtest trains; the champion was trained before M too, so
  both see M for the first time. A new version, the candidate's recipe refit on every day up to the end of M, is
  registered either way, and takes the `champion` alias only if the candidate's MAE on M is no worse than the
  champion's. A second run in the same month changes nothing.
- **Challenger** (ADR 0016): a second model, the production variant plus the load forecast, is refit monthly with
  the `challenger` alias and forecasts every day next to the champion, in `challenger_version` and
  `challenger_forecast_eur_mwh`. On a day whose load forecast was not in by the issue time it gives the champion's
  forecast (`challenger_fell_back`); the evaluation logs the arrival (`load_forecast_arrived_at`). The trial is the
  first 28 evaluated days from 7 January 2027, holidays left out: the challenger wins only with an MAE at least 1 %
  lower and a Diebold-Mariano p below 0.10 (check `challenger_vs_champion`); then it becomes the chosen variant, and
  the monthly gate decides the alias.
- **The live forecasts are the fresh test set.** From the first live day (23 December 2026) on, they are scored on
  months that no choice has seen. Future changes, such as the TSO load forecast (A65) or a gas price, are judged on
  those new months, not on the validation window or the holdout again.

## Known limits
Stated, not fixed now:
- **No gas price.** TTF and PSV set the price of the marginal gas plant most hours and are the main driver of Italian
  prices. Lagged prices carry part of it, so the model is slow to follow gas moves.
- **No TSO day-ahead load forecast** (ENTSO-E A65, process type A01). The lagged load from D-2 stands in for it. It is
  a strong feature and the first follow-up.
- **About two years of history** (from January 2025), including the move to 15-minute products in October 2025: the
  model uses hourly means, and has seen each season about twice.
- **Revisions:** the backtest uses the data as it is now. ENTSO-E revises load and generation, and the forecast at the
  time would have seen first versions; Open-Meteo's archived lead-2 values may differ slightly from what was fetched
  at 06:45 UTC.
- **Each zone sees only its own weather**, while the zones are coupled: wind in the South moves the North's price.
- **No neighbouring markets** (France, Switzerland, Austria, Slovenia, Greece) and no cross-border flows.
- **National holidays only:** no bridge days (*ponti*) and no local feasts.
