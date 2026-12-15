# 0011: ENTSO-E silver and gold

- Status: accepted
- Date: 2026-12-15

## Context
Bronze holds ENTSO-E prices, load and generation per zone and quarter-hour, as ENTSO-E sends them (ADR 0004).
Analyses and the price forecast want hourly values per zone and for Italy, shares of renewable generation, and data
tests that catch bad or missing data without failing forever on gaps the source itself has.

## Decisions

### Silver: one 15-minute grain
| Table | One row per |
|---|---|
| `day_ahead_prices_15min` | Zone and quarter-hour |
| `actual_load_15min` | Zone and quarter-hour |
| `generation_15min` | Zone, production type and quarter-hour |

**Bronze stays as sent, and silver names the market's resolution.** ENTSO-E sends the hourly prices from before
delivery day 2025-10-01 as quarter-hours, with one point per hour (ADR 0004). Silver adds `market_resolution_minutes`:
60 before 2025-09-30 22:00 UTC, the start of that delivery day in Italy, and 15 after. A test checks that the four
quarter-hours of every hour before it have one price.

**Generation and consumption are separate columns.** Pumped storage (B10) and other storage (B25) generate or consume
in a quarter-hour, never both (tested). Other types report a little consumption too, such as coal, oil, solar and
wind plants at rest. Nothing is netted.

**Suspect load is kept and marked.** A quarter-hour below a quarter of the zone's median over the 28 days before it
(`suspect_load_ratio`) gets `load_suspect`. A rolling median follows a zone's growth and seasons, which a fixed
threshold would not. In the history it marks 117 quarter-hours, mostly Calabria between October and December 2025
(3 to 90 MW where 700 is usual). Gold carries the mark to the hour and to Italy, so that analyses and the forecast can
leave those hours out. A warning test lists them.

### Gold: hourly, from complete hours only
| Table | One row per |
|---|---|
| `zone_hourly` | Zone and hour: price, load, generation, renewable shares, residual load, observed weather |
| `generation_mix_hourly` | Zone, hour and fuel group |
| `national_hourly` | Hour, for Italy |
| `price_vs_renewable_share` | Zone (or IT), UTC month and tenth of the renewable share |

**A value is the mean of four quarter-hours**, so MW equal MWh in the hour. An hour that lacks a quarter-hour gets no
value instead of a mean of fewer, and `price_quarters_present`, `load_quarters_present` and
`generation_quarters_present` say why. A national sum exists only when all seven zones have the value. Rows have the
UTC hour and the Europe/Rome time and date, which is also the price's delivery day.

**What counts as renewable** is a column of `transform/reference/production_types.csv`, `renewable_fraction`, by the
Eurostat convention: 1 for biomass, geothermal, hydro (run-of-river and reservoir), marine, other renewable, solar
and wind; 0.5 for waste, whose biodegradable half is renewable; 0 for fossil fuels, nuclear and "other" (B20).

**Storage is neither generation nor renewable.** It gives back energy generated before, partly from imports and gas,
so counting it would count that energy twice. Its output and pumping stay visible in their own columns.

**Two shares, both named.** `renewable_share` is renewable generation over generation, storage left out: the share
of the zone's or Italy's own production. `renewable_share_of_load` divides by load instead. Italy imports about 15%
of its electricity, so the second is lower; for an exporting zone it can exceed 1.

**The national price is a proxy and says so.** `national_price_proxy_eur_mwh` weights each zone's price by its
actual load, per quarter-hour, then averages over the hour; weighting the hourly means instead would be wrong once
prices change within the hour. It is not the official PUN Index GME, which GME weights by the purchases accepted on
its day-ahead market. Actual load differs from those purchases (losses, plants' own use, forecast errors).

**Monthly rows rebuild whole months.** `price_vs_renewable_share` widens a run's days to their UTC months
(`window_grain: month`), because a changed day changes its month.

### Reference tables
Three CSV files in `transform/reference`, read by ephemeral models. Not dbt seeds: a seed is a table, and dbt cannot
rebuild tables on our Iceberg catalog (ADR 0007).

- `production_types.csv`: fuel group, renewable fraction, wind or solar, storage.
- `price_limits.csv`: the harmonised minimum and maximum clearing prices, from the delivery day they apply.
- `source_gaps.csv`: what the source never published.

**Price limits**, checked on 2026-12-15. The methodology of the day-ahead market coupling (ACER Decision 01/2023,
amended by Decision 02/2026, Annex I) sets reference values of +4,000 and -500 EUR/MWh (Art. 3). They move with events
(Art. 4): the maximum rises by 500 when a price exceeds 70% of it twice within 30 days, the minimum falls by 100 when
a price falls below 70% of it likewise. The minimum fell to -600 from trading day 28 May 2026 (delivery from 29 May),
after prices on 26 April and 1 May 2026 (SDAC communication note of 7 May 2026). We found no rise of the maximum. Under
the earlier rule it went to +5,000 from 20 September 2022; we could not confirm from a primary source that it
returned to +4,000 with Decision 01/2023, and the NEMO Committee's site did not answer. The file therefore uses the
lower value, +4,000, so that the test is never looser than the market. Italian prices stayed below 500 EUR/MWh in
the data. A price above the file's maximum fails the test: check the SDAC notices before calling it bad data.

**Known source gaps.** Generation is missing in every zone on 2026-11-19 from 09:45 to 23:00 UTC (ADR 0004). The
completeness test allows exactly the gaps in the file and stays exact everywhere else. A warning test reports a gap
that ENTSO-E has filled since, so that it can be removed; the weekly 60-day fetch would pick such a fill up
(ADR 0006).

## Known caveats
- **Negative prices.** ENTSO-E shows no negative Italian price up to 2026-12-15; the lowest is exactly 0, in 5,428
  quarter-hours. Press reports say that the South, Calabria and Sicily cleared at -0.01 EUR/MWh on 14 October 2026
  ([Modo Energy](https://modoenergy.com/research/en/italy-first-negative-day-ahead-prices)); ENTSO-E has 0 for those
  zones and days, in the raw responses too. ENTSO-E stays the source of truth here: the difference is noted, not
  corrected. The tests allow negative prices down to the harmonised minimum.
- **ENTSO-E does not see all of Italy's generation.** Compared with Terna's 2025 balance (below), it misses a quarter
  of solar and hydro and over half of bioenergy, probably small plants on the distribution grid. Wind and geothermal
  match. Shares from these tables describe what ENTSO-E reports, not Italy's official figures.
- **Not republishable.** Gold contains ENTSO-E values, which may not be republished without the owners' agreement
  (ADR 0004).

## Checked against Terna, 2025
Terna's [monthly report for December 2025](https://www.rinnovabili.it/wp-content/uploads/2026/01/Rapporto_mensile_dicembre_25_8de58e4159b881a.pdf) gives the year's balance (page 5). Our values are sums of `national_hourly`, all
8,760 hours complete; ours exclude storage output, Terna's include it.

| GWh | Terna | Ours (ENTSO-E) | Ours / Terna |
|---|---|---|---|
| Demand (Terna) / load (ENTSO-E) | 311,324 | 277,110 | 89% |
| Net production | 268,420 | 221,871 | 83% |
| Renewable production | 127,978 | 97,106 | 76% |
| of which solar | 44,290 | 33,967 | 77% |
| of which hydro | 41,365 | 30,059 | 73% |
| of which wind | 21,363 | 21,247 | 99% |
| of which bioenergy (Terna: biomass) | 15,699 | 6,573 | 42% |
| of which geothermal | 5,261 | 5,260 | 100% |
| **Renewable share of production** | **47.7%** | **43.8%** | |
| **Renewable share of demand / load** | **41.1%** | **35.0%** | |

Our bioenergy is biomass, other renewable and half of waste. Terna's renewable production is hydro without pumping,
biomass, geothermal, wind and solar.

## Consequences
- `make dbt-build` or a Dagster materialization builds and tests all of silver and gold; the full history (2025-01-01
  to 2026-12-16) took under four minutes in one run.
- Changing a renewable fraction, a price limit or a gap is a reviewed change to a CSV file, followed by a full
  rebuild (`full_rebuild: true`).
- The forecast can use `zone_hourly` and `national_hourly` directly, leaving out hours with `load_suspect`.
