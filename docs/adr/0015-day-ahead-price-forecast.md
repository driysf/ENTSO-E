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

### MLflow on SQLite and SeaweedFS, UI on demand
Runs go to a SQLite file in a Docker volume, artifacts to a SeaweedFS bucket, `mlflow`, with its own key, which
cannot reach the lakehouse or the raw bucket. The training container writes both directly, so no MLflow server has to
run: `make mlflow` starts the UI when wanted, outside `make up`, because the stack's memory is budgeted (ADR 0013).
Postgres already runs and could hold the runs, but SQLite keeps MLflow's schema migrations away from Dagster's and
Lakekeeper's databases.

### Its own workspace member
`ml/` is a uv workspace member, `eurogrid-ml` (ADR 0001), with LightGBM, MLflow and boto3 (for the S3 artifacts).
Italian holidays are computed in code (fixed dates and Easter) rather than with a holidays package. The training
runs in a container on the Compose network, like dbt, because the lakehouse is reachable from there.

## Consequences
- The backtest measures what the daily job can do, within the limits below.
- The forecasts and backtest predictions are derived from ENTSO-E data: they stay in the local lakehouse and MLflow.
- Every image of the workspace now carries LightGBM and MLflow (ADR 0001 installs all members in the base image), and
  the base image gains `libgomp1`, which LightGBM needs.
- Known limits, stated rather than fixed now:
  - No gas price (TTF, PSV), the main driver of Italian prices; lagged prices capture it only in part and late.
  - No TSO day-ahead load forecast (ENTSO-E A65, process type A01); the lagged load stands in for it. It is the
    first follow-up.
  - About two years of history, including the move to 15-minute products in October 2025; the model uses hourly
    means.
  - The backtest sees data as revised since, not the first versions that were available at the time.
  - Each zone sees only its own weather, although the zones are coupled; no neighbouring markets or flows.
