# 0015: A day-ahead price forecast, issued before the auction

- Status: accepted
- Date: 2026-12-22

## Context
Phase 4 asks for a day-ahead price (or load) forecast, tracked in MLflow and retrained on a schedule by Dagster. A
day-ahead forecast is only worth something if it exists before the auction, and a backtest is only honest if every
input it uses existed then. The lakehouse holds prices, load and generation per zone from January 2025, and weather
forecasts as they were issued one and two days ahead (ADR 0005). [docs/ml-spec.md](../ml-spec.md) gives the details.

## Decisions

### Forecast prices, issued at 10:00 on D-1
We forecast prices rather than load: they are what a trader bids on, and they depend on load, so a price model
already needs load-like features. The forecast covers every hour of the Rome delivery day D (23 to 25 hours) for the
seven zones, and is issued on D-1 at 10:00 Rome time, two hours before the SDAC auction closes.

### An as-of feature builder, from publication rules
Each source has a rule for when a row becomes available to this pipeline: prices for day X at 16:00 UTC on X-1, load
and generation for UTC day X at 07:00 UTC on X+1, lead-2 weather forecasts for UTC day X at 07:00 UTC on X-1. The
rules follow our fetch schedules, which come after the sources publish. The builder takes an issue time, drops every
row that was not yet available, and computes the features from what is left. Leakage is then prevented by
construction, not by checking each feature's lag: a test plants extreme values in every row published after the
issue time and shows that no feature changes. The same builder serves the backtest and, later, the daily forecast.

Only lead-2 weather forecasts are used. Lead 1 is issued after the auction for the afternoon hours (ADR 0005).

### Two naive baselines
The same hour yesterday, and the same hour last week. Skill, `1 - MAE_model / MAE_baseline`, says how much of the
naive error the model removes; it is also how the README reports results, since prices derived from ENTSO-E data may
not be republished (ADR 0004).

### One LightGBM model for all zones
One gradient-boosted tree model, with the zone as a categorical feature. Trees handle the non-linear effects (the
power curve of wind, the price floor at 0) and missing lags without imputation. One model for all zones has seven
times the data of a model per zone, and the zones are coupled; models per hour of the day would split the data 24
ways again. Hyperparameters are fixed in code and not tuned on the test months, which would make the backtest
optimistic.

### Walk-forward backtest, month by month
For each of the most recent complete months, the model is trained on every day before it and tests on the month,
then retrained for the next. This matches a monthly retraining in production. Random splits would put hours of the
same day, with the same weather and prices, on both sides.

### Model selection on a validation window, then a final holdout once
The 12 months of the first backtest (December 2025 to November 2026) are split in two:

- **Validation, December 2025 to August 2026** (9 months, walk-forward as above). Every variant is compared here,
  and only here.
- **Holdout, September to November 2026** (3 months, walk-forward as above). It is run once, with the chosen
  variant, after the choice; whatever it shows is reported, and nothing is changed because of it.

The rule, fixed before any variant is run: the variant with the lowest validation MAE (all zones and hours) is
chosen, unless it beats the simpler one by less than 1 %, in which case the simpler one is. Raw price is simpler
than a residual target, and the step-2 features simpler than the new ones. The variants:

- Target (a): the raw price (the first backtest's model).
- Target (b): the price minus `price_mean_7d`. Target (c): the price minus `price_d1`. The model forecasts the
  residual and the anchor is added back, so the trees forecast a change instead of a level they may never have
  seen.
- New features, each tried with every target: `d1_is_holiday` and `d7_is_holiday` (the anchor days, Sundays counted
  as holidays) and Italy-wide lead-2 weather (the mean wind at 100 m and radiation of the seven zones) on every row.

Chosen: **the change from yesterday (c), with the new features**. Validation MAE, as a ratio to the first
backtest's model (raw price, first features) on the same months:

| Target | First features | New features |
|---|---|---|
| (a) raw price | 1.000 | 0.976 |
| (b) minus the 7-day mean | 0.989 | 0.958 |
| (c) minus yesterday's price | 0.977 | **0.946** |

Skill on the validation window goes from 0.14 to 0.19 against yesterday and from 0.32 to 0.36 against last week.
Each change helps on its own and they add up; (c) beats (b) by 1.2 %, just over the rule's margin.

The holdout is not pristine: its months were in the first backtest's report, with target (a), and the variants were
proposed after reading that report. It is unseen for every new variant, and no choice is made on it.

### MLflow on SQLite and SeaweedFS, UI on demand
Runs go to a SQLite file in a Docker volume, artifacts to a SeaweedFS bucket, `mlflow`, with its own key, which
cannot reach the lakehouse or the raw bucket. The training container writes both directly, so no MLflow server has to
run: `make mlflow` starts the UI when wanted, outside `make up`, because the stack's memory is budgeted (ADR 0013).
Postgres already runs and could hold the runs, but SQLite keeps MLflow's schema migrations away from Dagster's and
Lakekeeper's databases. The UI runs with MLflow's job execution off: otherwise it starts three job workers for its
GenAI features, at about 190 MB each, and broke its 768 MB cap on the first page.

### Its own workspace member
`ml/` is a uv workspace member, `eurogrid-ml` (ADR 0001), with LightGBM, MLflow and boto3 (for the S3 artifacts).
Italian holidays are computed in code (fixed dates and Easter) rather than with a holidays package. The training
runs in a container on the Compose network, like dbt, because the lakehouse is reachable from there.

### In production: Dagster, MLflow's registry, and the live days as the test set
- **The daily forecast** runs at 10:00 in the schedule's `Europe/Rome` timezone, not at a fixed UTC hour, so the issue
  time stays 10:00 across the clock changes. It writes `gold.price_forecast`, one partition per delivery day, replaced
  on rerun, with the model version and both baselines on every row. The partitions are UTC days keyed by the Rome
  delivery date, because Dagster maps partitions only within one timezone: delivery day D then reads the UTC days
  D-1 and D of `gold.zone_hourly`. The table is written from Python with PyIceberg, like bronze, since no dbt model
  computes it.
- **The evaluation** reruns whenever the forecast or the day's prices change, and writes only when every hour has its
  price. Its check warns when the skill against last week over 14 days drops below 0: a model that loses to last
  week's price is broken. The skill against yesterday is in the check's result but does not warn: on weekdays it
  hovers around 0, so it would warn every week.
- **The champion** is the version of the registered model `day-ahead-price` that has MLflow's `champion` alias. The
  monthly retraining compares models that have both never seen the month just ended: the candidate trained before
  it, as in the backtest, and the champion, trained a month earlier. The version it registers is the same recipe
  refit up to the end of that month, which is what forecasts next; it is registered either way, and becomes the
  champion only if the candidate is no worse. The decision, its reason and both scores are tags of the version. A
  champion older than one month (if a retraining was missed) is still judged fairly: it has not seen the month either.
- **From now on, the live forecasts are the fresh test set.** The validation window and the holdout have served their
  purpose; changes such as the TSO load forecast (A65) or a gas price are judged on months after 23 December 2026, the
  first live day, against the champion on the same days.

## Measured
On the lakehouse of 22 December 2026 (2025-01-01 to 2026-12-22), in the `ml` container:

- Reading the sources takes 0.5 s and building the features of 721 delivery days 20 s; every feature is present in
  more than 99 % of the rows (the gaps are the first week and data not yet published).
- The 12-month backtest takes 111 s and peaks at 612 MiB (capped at 1 GB); the comparison of six variants on the
  validation window, 6 minutes; the holdout, 58 s and 549 MiB. The MLflow UI idles at about 440 MiB.

First backtest (raw price, first features):

- Skill over December 2025 to November 2026: **0.14 against yesterday, 0.32 against last week**. Against last week
  it is positive in every month, zone and hour. Against yesterday it is negative in July, at night (20:00 to 05:00)
  and on holidays; most of the gain comes on Mondays (0.47) and Saturdays (0.21), when yesterday was a different
  kind of day. Sicily gains least.
- The lagged prices hold about 70 % of the gain (`price_d1` alone 40 %); calendar features about 15 %; weather under
  10 %.
- What it misses: a rising price level, which trees cannot extrapolate and lagged prices show late (the forecast was
  biased low from June to October); hours at zero price; and the 18 % of hours whose price moved most from the day
  before, which carry 42 % of the error. A gas price, the TSO load forecast and a target relative to recent prices
  are the first things to try.

In Dagster (22 December 2026): the first retraining took 68 s, and the code server's container peaked at 1.5 GiB while
it ran in it. A daily forecast takes 17 s; the first evaluation ran two minutes after the prices reached gold. The code
server idles at 0.37 GiB, 0.05 GiB more than before the forecast, because MLflow and LightGBM are imported only by the
runs that use them (importing them with the definitions cost 0.12 GiB).

Chosen model (change from yesterday, new features), after the selection above:

- **Holdout, September to November 2026, run once: skill 0.14 against yesterday, 0.32 against last week.** The
  first model scored 0.15 and 0.32 on the same months: the chosen model's MAE is 0.5 % higher. The gain found on
  validation did not hold on the holdout.
- The gain is seasonal. Month by month, against the first model, the chosen model's MAE is 5 to 8 % lower from
  February to August, and level or higher from September to January (up to 2 % higher in December and November).
  The new features are about national wind and sun, which shape prices most in the sunny months; in autumn and
  winter the price level moves with gas, and the forecast was biased low in every holdout month, as the first one
  was. Nine validation months hold one spring and summer only, and choosing among six variants on them flatters the
  winner a little.
- On the holdout, against yesterday: positive in every zone (Sicily least) and every hour from 06:00 to 01:00,
  still negative from 02:00 to 05:00; most of the gain on Mondays (0.42) and Saturdays (0.27), slightly below 0
  from Wednesday to Friday; negative on the two holidays (both Sundays). Hours at zero price, 2 % of the rows, carry 8 %
  of the error, and no better than yesterday's price; the 29 % of hours whose price moved most from the day before
  carry 58 %.
- National wind is now the second feature by gain (13 %), after `price_d1` (16 %); national radiation 7 %. The
  lagged prices hold about 45 % of the gain, the calendar features about 27 % (the new lag-day flags 4 %), each
  zone's own weather 6 % and its lagged load and renewable share 2 %.
- The chosen variant stays the production model: the holdout is reported, not used to choose again. The next
  variants (the TSO load forecast, a gas price) are judged on a validation window that includes autumn.

## Consequences
- The backtest measures what the daily job can do, within the limits below.
- The forecasts and backtest predictions are derived from ENTSO-E data: they stay in the local lakehouse and MLflow.
- LightGBM, MLflow and `libgomp1` (which LightGBM needs) go only into the images that train or forecast: `ml` and
  `dagster`, about 0.45 GB more each, and the test image. The base image installs every other member (ADR 0001), so
  the dashboard, simulator and Spark images stay as they were. Since `ml` and `dagster` install it each, the images
  take about 0.45 GB more in all than when it was in the base image.
- `.env` needs a third SeaweedFS key, `ML_S3_ACCESS_KEY` and `ML_S3_SECRET_KEY`. Dagster has it too, and the
  MLflow volume, so its runs can read and register models.
- The orchestration member depends on the ml member, so the base image now installs only what the dashboard,
  simulator and Spark images run (the dashboard, ingestion and streaming members): those images lost Dagster and dbt
  as well, about 0.5 GB each.
- A fresh stack has no champion: `make retrain` makes the first one, and until then the daily forecast fails, which
  the run-failure email reports.
- Known limits, stated rather than fixed now:
  - No gas price (TTF, PSV), the main driver of Italian prices; lagged prices capture it only in part and late.
  - No TSO day-ahead load forecast (ENTSO-E A65, process type A01); the lagged load stands in for it. It is the
    first follow-up.
  - About two years of history, including the move to 15-minute products in October 2025; the model uses hourly
    means.
  - The backtest sees data as revised since, not the first versions that were available at the time.
  - Each zone sees only its own weather, although the zones are coupled; no neighbouring markets or flows.
