# 0005: Weather from Open-Meteo: ERA5, past forecasts and where we sample

- Status: accepted
- Date: 2026-12-14

## Context
Weather drives renewable generation and, through it, prices. We need observed weather for analysis, and forecasts
as they were known at the time for the price model. [Open-Meteo](https://open-meteo.com/) offers both without a key.
Its free tier is for non-commercial use, is limited to 10,000 calls per day, and requires attribution (CC BY 4.0).

Like ENTSO-E, each response is landed before it is parsed ([ADR 0004](0004-entsoe-client.md)).

## Requests: one zone, up to 14 days
Open-Meteo's limits (600 calls per minute, 5,000 per hour, 10,000 per day) do not count HTTP requests. A request costs
one call per location for up to 14 days and 10 variables, and more beyond that: its
[pricing page](https://open-meteo.com/en/pricing) counts four weeks as three calls. We assume that each of our three
points counts as a location.

| Days per request | Cost of 2025-01-01 to 2026-12-14, both datasets |
|---|---|
| 1 | about 30,000 calls: three days of quota |
| **14** | **about 2,150 calls** |
| 28 | about 3,200 calls |

So we ask for 14 days at a time, and a run covers 28 days. Such a response is landed once, under
`<zone>/<first day>_<last day>/`. A rebuild uses, for each day, the newest response that covers it.

## Observed weather: ERA5 only
By default the archive fills recent hours from forecast models without saying so. On 2026-12-14 at 16:45 UTC it
returned "historical" values for 23:00 the same evening. We request `models=era5`, so that every row comes from the
same reanalysis.

The cost is a delay: that day, ERA5 ended on 8 December. Unpublished hours come back as nulls. We treat them like an
empty response: no rows are written and a warning is logged. An hour counts as available only if all its variables
are present. The run metadata counts the rows skipped this way as `dropped_hours`: one per point, hour and lead time.

## Forecasts: store leads 1 and 2, use only lead 2 for prices
The previous-runs API returns each hour as it was predicted 1 or 2 days earlier (`lead_days`).

**Lead 1 leaks information into a day-ahead price model.** Bids for day D close at noon (Italian time) on D-1. The
lead-1 value for an hour h of day D was predicted 24 hours before h, so for every hour after noon it was issued
*after* the auction closed:

| Delivery hour on day D | Lead 1 issued | Lead 2 issued | Auction closed |
|---|---|---|---|
| 09:00 | D-1, 09:00 | D-2, 09:00 | D-1, 12:00 |
| 18:00 | **D-1, 18:00 (too late)** | D-2, 18:00 | D-1, 12:00 |

A model trained on lead 1 would look better in backtests than it can ever be in production. Lead 2 is at least 48
hours old for every hour of the day, so it is always known in time. **Only lead 2 may be a feature of the price
model.** Lead 1 is kept for other uses, such as measuring how forecasts improve.

Two limits of the source:
- For days that have not ended, part of the lead-1 values cannot have been issued yet, so the API must be filling
  them from an earlier run. Recent days are therefore fetched again.
- 100 m wind was missing in our sample from February 2024 and present in January 2025. Partitions start on
  2025-01-01.

## Where we sample: at the plants, not at the centre of the zone
We want the weather that moves generation, so the three points of each zone sit on clusters of wind and solar
plants. We grouped plants into cells of 0.5 degrees, ranked the cells in each zone, and used the average position
of the plants in the chosen cells:

- **Wind**: number of turbines in [OpenStreetMap](https://www.openstreetmap.org/copyright) on 2026-12-14 (10,395
  mapped in and around Italy; those tagged below 0.2 MW were ignored).
- **Solar**: capacity in the [WRI Global Power Plant Database](https://github.com/wri/global-power-plant-database)
  (CC BY 4.0).

We did not simply take the top three cells. We preferred cells where both technologies meet and points that are far
apart, because neighbouring cells have nearly the same weather.

| Zone | Latitude | Longitude | What is there |
|---|---|---|---|
| North | 44.98 | 11.61 | Solar, 158 MW: lower Po valley, Veneto |
| North | 44.85 | 8.80 | Solar, 41 MW: southern Piedmont |
| North | 44.36 | 8.41 | Wind, 44 turbines: Ligurian Apennines |
| Centre-North | 43.46 | 10.61 | Wind, 67 turbines: hills south of Pisa, Tuscany |
| Centre-North | 44.16 | 11.40 | Wind, 28 turbines: Apennines north of Florence, Tuscany |
| Centre-North | 43.31 | 13.35 | Solar, 28 MW: Marche |
| Centre-South | 41.32 | 15.00 | Wind, 577 turbines: northern Campania |
| Centre-South | 41.90 | 14.43 | Wind, 122 turbines: southern Abruzzo |
| Centre-South | 42.40 | 11.59 | Solar, 276 MW: northern Lazio |
| South | 41.40 | 15.47 | Wind, 585 turbines, and solar, 84 MW: Foggia plain, Puglia |
| South | 40.61 | 15.91 | Wind, 509 turbines: Basilicata |
| South | 40.53 | 17.91 | Solar, 204 MW: Salento, Puglia |
| Calabria | 38.84 | 16.44 | Wind, 284 turbines, and solar, 24 MW: central Calabria |
| Calabria | 39.00 | 17.05 | Wind, 262 turbines: Ionian coast |
| Calabria | 39.63 | 16.31 | Wind, 52 turbines, and solar, 9 MW: northern Calabria |
| Sicily | 37.85 | 13.50 | Wind, 131 turbines, and solar, 33 MW: inland from Palermo |
| Sicily | 37.99 | 15.03 | Wind, 154 turbines: north-east |
| Sicily | 37.00 | 14.52 | Solar, 61 MW: south-east |
| Sardinia | 40.85 | 8.93 | Wind, 217 turbines: north |
| Sardinia | 39.36 | 8.97 | Solar, 66 MW: Campidano plain |
| Sardinia | 39.19 | 8.42 | Wind, 45 turbines: south-west |

The coordinates and technologies live in one file, `weather_points.csv` next to the Open-Meteo client. Ingestion
and dbt both read it, so they cannot disagree.

## Known gap: no weather for demand
The points follow generation. There are no population-weighted city points, so temperature here is a weak proxy for
heating and cooling demand in places such as Milan, Rome or Naples. This limits any load model, and a price model as
far as demand moves prices. **To revisit in Phase 4**, when the forecast model shows whether it matters: the likely fix
is a second set of points for the largest cities of each zone, weighted by population.

## Consequences
- The plant data is uneven. Turbines are counted, not weighted by size. The solar database lists only a small part
  of today's capacity and no small rooftop systems. The points mark where plants cluster, not how much they produce.
- Averaging points into a zone value is left to dbt (ADR 0007), where weights can change without fetching anything
  again.
- Rows carry their coordinates, so moving a point later does not change the meaning of old rows.
