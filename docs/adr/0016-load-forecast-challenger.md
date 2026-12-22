# 0016: The TSO's load forecast as a feature, tried by a challenger on the live days

- Status: accepted
- Date: 2026-12-22

## Context
ADR 0015 named the TSO's day-ahead total load forecast (ENTSO-E document type A65, process type A01) as the first
follow-up: lagged actual load is two days old at the issue time, and the forecast is what the market itself sees.
ADR 0015 also made the live forecasts the fresh test set: a change is judged on days that no choice has seen, not on
the validation window or the holdout again.

The forecast has to be published by 10:00 CET on the day before delivery (Regulation 543/2013, article 6.1.b): two
hours before the auction's gate closure, which is exactly our issue time. On 22 December 2026 the forecast of the 23rd
was already published at 16:27 UTC, and that of the 24th was not. ENTSO-E does not say when a past forecast first
appeared.

## Decisions

### Ingest it like the other ENTSO-E data, but keep when it arrived
A new dataset, `LOAD_FORECAST`, lands under `A65_A01`, apart from the actual load, which shares its document type.
`bronze.load_forecast` keeps the `ingested_at` of each row's first fetch: a fetch again takes the new values but not
the new time. `silver.load_forecast_hourly` averages complete hours and keeps the latest first arrival as
`arrived_at`.

A schedule fetches today and tomorrow (UTC) every half hour from 05:00 to 13:30 UTC, and at 09:50 Rome time, until
every zone has every quarter-hour of tomorrow's Rome day, and then skips. The 09:50 fetch catches a forecast published
just before the issue time, which the half-hourly ones would only see after it. Tomorrow's Rome day starts at 23:00 UTC today, so a fetch of it
touches today's UTC day too; keeping the first arrival stops that from making today's rows look late.

### Available from its arrival; the history is an assumption
For the price forecast, a row of Rome day D is available from when it arrived, if that was before D began. The
backfilled history arrived months later and has no true arrival: it is assumed available at the issue time, which is
what the rules require. The backtest therefore shows what the feature is worth if it is always there by 10:00; the
live days show whether it is. A forecast that arrives after 10:00 is missing for that day, in production and in every
later training set alike.

### A challenger on the live days, not another backtest choice
The challenger is the production variant (ADR 0015) plus two features: the zone's load forecast for the hour and
Italy's (the sum of the zones). The monthly retraining refits it next to the champion and moves the `challenger` alias
of the same registered model, with no gate. Every daily forecast has a column for it, and its version, next to the
champion's; a challenger that fails to load or forecast leaves them empty and never stops the champion.

The trial's rule, fixed now, before any live result (first written on 22 December 2026, and tightened the same day,
before the first live forecast):

- **The days.** The first **28 evaluated days from 7 January 2027**, national holidays left out: 7 January to 3
  February, unless days are missing. 24 December to 6 January is left out: the holiday weeks are unlike the rest of the
  winter, and both models forecast them badly in ways that say little about the load forecast. Both models still
  forecast those days, and they are evaluated like any other.
- **The input must have been there.** Every day the evaluation logs when the last hour of the day's load forecast
  reached us (`load_forecast_arrived_at`; empty if it never did). If it was not complete at the issue time, the
  challenger gives the champion's forecast that day (`challenger_fell_back`), so the day counts as a tie, and the check
  reports how many days that was. The trial thus measures the model as it would run, late data included.
- **The verdict.** The challenger wins only if, over those days, its MAE is at least **1 % lower** than the champion's
  **and** a Diebold-Mariano test of their daily mean absolute errors gives **p < 0.10**: two-sided, with the
  small-sample correction of Harvey, Leybourne and Newbold, against Student's t with n - 1 degrees of freedom. The
  check `challenger_vs_champion` reports both MAEs, the test and the verdict, and never fails: the decision is a
  person's.
- **Then.** If it wins, the chosen variant becomes the challenger's (`model.CHOSEN`, a code change), and the next
  monthly retraining judges it against the champion on the month just ended, as every new version is; only then may
  it take the `champion` alias. Otherwise the challenger is dropped (`model.CHALLENGER = None`).
- The backtest on the validation window is a first look only: it is reported, and decides nothing.

### Add columns to gold, do not rewrite it
`gold.price_forecast` and `gold.price_forecast_evaluation` existed before the challenger. The new columns, all
optional, are added at the end by Iceberg schema evolution: `challenger_version`, `challenger_forecast_eur_mwh` and
`challenger_fell_back` in both, and `load_forecast_arrived_at` in the evaluation. The first day's rows have them
empty.

## Measured
- The history, January 2025 to tomorrow: every zone and hour but seven, which are missing at the source. The first
  live arrival will be the forecast of 24 December, fetched by the polling schedule.
- **First look, validation window (December 2025 to August 2026), decides nothing**: skill 0.18 against yesterday and
  0.35 against last week, as the champion's 0.19 and 0.36; the challenger's MAE is 0.3 % higher. Italy's load
  forecast is the third feature by gain (11 %), after `price_d1` and national wind; it seems to take gain from the calendar
  and the lagged load rather than adding accuracy. On this evidence the challenger is not expected to win, and the
  live days decide.

## Consequences
- About 7 more ENTSO-E requests on each half-hour tick until tomorrow's forecast is in, usually a few ticks a day.
- The backtest of the challenger is optimistic in one known way: its history always has the feature. The live trial
  is not.
- If the TSO often publishes after 10:00 CET, the feature is missing on those days and the challenger loses: that is
  the honest answer, since a forecast issued at 10:00 cannot use it.
- Known limits: the trial is one month long, in winter. The test and the 1 % margin guard against a lucky month, not
  against a season. With 28 days the test is weak: a real gain of a few percent may well not reach p < 0.10, and the
  champion then stays. That is the intended bias: a change has to show itself.
- `scipy` becomes a direct dependency of the ML package, for the test's t distribution (LightGBM already installed
  it).
