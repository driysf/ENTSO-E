# 0004: Our own ENTSO-E client, landing raw responses first

- Status: accepted; verified against the real API on 2026-12-15 (see below)
- Date: 2026-12-14

## Context
We need day-ahead prices (A44), actual load (A65) and generation per type (A75) for seven Italian bidding zones.
The API returns XML, and ENTSO-E **revises actuals after publication**, so a day fetched once is not final.

## Prior art
[entsoe-py](https://github.com/EnergieID/entsoe-py) is the established Python client. We consulted it for the query
codes, zone codes and response quirks. We do not depend on it because it returns pandas objects, does not expose
which values were filled in, and hides the parsing that this project is meant to show. The price is that we
maintain our own parser.

## Decisions
**Up to 30 UTC days per request, four zones at a time.** A request takes about 18 seconds whatever it covers (2
or 6 days measured the same), so the number of requests sets the time, not the request rate. A backfill run covers
30 days with one request per zone, and a daily window (at most 9 days) is one request per zone. The three ENTSO-E
assets share one Dagster pool, so only one run talks to the API at a time, at no more than 200 requests a minute.
Any day can still be fetched again on its own: requests follow the days asked for.

**Land first, parse second.** Every response that holds data is stored byte for byte before it is parsed:

    s3://raw/entsoe/<document_type>/<zone>/<days>/<fetched_at>.xml            the response
    s3://raw/entsoe/<document_type>/<zone>/<days>/<fetched_at>.request.json   the request parameters, without the token

`<days>` is the UTC day, or `<first>_<last>` for a request that covers several days. Files are never replaced, so
every revision is kept. Bronze can be rebuilt from them, also after a parser bug: for each day, a rebuild reads the
newest response that covers it. Errors and "no matching data" answers are not landed, so a rebuild never prefers
them to older data; errors are raised with an excerpt of the body (token removed), which the run log keeps. The
ingestion service has its own key, which only reaches the `raw` bucket.

**Fill repeated values, and say so.** With curve type A03 the API omits a point that equals the previous one. The
parser restores it and sets `is_filled`. With any other curve type a missing point is a real gap and stays one.

**`ingested_at` is the time of the fetch**, not of the parsing, so a rebuild gives identical rows.

**Fail loudly.** Unknown resolutions, units or structures raise an error instead of being skipped. Nothing is lost,
because the response has already been landed. "No matching data" is a normal, empty result.

**Keep the token out of sight.** The API takes it as a URL parameter, and httpx logs URLs. A log filter redacts it,
and errors never include the URL.

## Data licence
ENTSO-E's [terms of use](https://eepublicdownloads.entsoe.eu/clean-documents/mc-documents/transparency-platform/ENTSOE_Transparency_Terms_Conditions.pdf)
(clause 5) ask every user to name the ENTSO-E Transparency Platform as the source, and to respect the copyright of
the data's primary owner: anyone who republishes data that is not on the
[list of data available for free re-use](https://eepublicdownloads.entsoe.eu/clean-documents/mc-documents/transparency-platform/List_of_Data_available_for_reuse.pdf)
(last changed 28 October 2019) needs that owner's agreement first. Our three datasets are not on it: actual total
load (article 6.1.a of the Transparency Regulation), day-ahead prices (12.1.d) and actual generation per type
(16.1.b and c). Their owners are Terna and the power exchange.

So we use the data, but this public repository never publishes real values:

- **Test fixtures** keep the real structure with generated values (`tests/fixtures/entsoe/generate.py`). Real
  recordings stay in a git-ignored folder, for an optional `make test-recorded`.
- **The lakehouse is local.** Its data is not part of the repository.
- **Constraint on the public dashboard (Phase 4):** it must not show these datasets, or values derived closely
  enough to recover them, without the owners' agreement. Datasets that are on the free list, such as cross-border
  physical flows and load forecasts, can be shown with attribution.
- The README names the ENTSO-E Transparency Platform as the source.

## Revisions
The daily schedules fetch a trailing 7-day window again and replace those days in bronze
([ADR 0006](0006-bronze-writes.md)). Once a week they fetch the last 60 days again, for later revisions and
fills. Anything older is only picked up by a manual backfill.

## Verified
The client was first built without a token, against XML written by hand. On 2026-12-15 it was checked against
real responses: every zone and dataset for two recent days, the week of the switch to quarter-hourly prices
(28 September to 3 October 2025) and both changes of daylight saving time (30 March and 26 October 2025). Then
the same periods and the last 30 days went through Dagster into bronze.

- [x] **The query parameters** of the three datasets are right.
- [x] **All seven zones** publish load and generation, at 15 minutes.
- [x] **Curve type A03 everywhere**, as ENTSO-E documents: a point equal to the previous one is left out, in prices,
  load and generation. The parser fills it in and sets `is_filled`.
- [x] **"No matching data"** is HTTP 200 with an acknowledgement (code 999). **A wrong token** is HTTP 401 with an
  acknowledgement, "Authentication failed.". **The new platform's gateway** sometimes answers HTTP 599 with a
  JSON error (2 of 87 requests); a retry usually works.
- [x] **No auction sequences** in any price response. The column stays, empty.
- [x] **Rate limit**, from ENTSO-E's help centre (updated 2 December 2026), not tested: 400 requests a minute per
  token. A token that sends more is blocked for about 10 minutes, and gets HTTP 429. The client stops the run
  on a 429 instead of retrying, and sends at most 200 requests a minute.

What the real responses showed beyond the checklist:

- **Quarter-hourly prices from 1 October 2025.** Before, prices were hourly, and the API sends them as
  quarter-hours: only the first of each hour is given and the other three repeat it (`is_filled`). The resolution
  column says 15 minutes either way; silver averages to hours.
- **Delivery days follow Italian time.** A request for UTC days returns whole delivery days, including the 23- and
  25-hour days of daylight saving time; the parser keeps the quarter-hours of the requested UTC days, which are
  always 96.
- **Storage changes direction.** Pumped storage (B10) and other storage (B25) appear as generation or as
  consumption in each quarter-hour, never both.
- **The source has gaps.** On 2026-11-19 no zone has generation between 09:45 and 23:00 UTC. Bronze keeps what was
  published; finding such gaps is the job of the quality checks (Phase 2).
- **Request time.** About 18 seconds per request, whether it covers 2 or 6 days, which is why requests cover up to
  30 days.

Bronze after the verification backfill: every zone-day has 96 quarter-hours in all three tables, except
generation on 2026-11-19 (the gap above) and the last hour of today's prices (it belongs to tomorrow's delivery
day, published in the afternoon), and no key appears twice. Fetching the
switch week again gave the same content, and rebuilding it from the landing area gave identical rows, including
`ingested_at`.

The full backfill, 1 January 2025 to 14 December 2026, took 76 minutes: 24 runs of up to 30 days per dataset, one
after the other in the shared pool, about 500 requests in all. Bronze then held 479,808 price rows (to 15 December), 479,136 load rows and
4,993,736 generation rows. Every zone-day has 96 quarter-hours and no key appears twice. The only exception is the
2026-11-19 generation gap. One generation run (29 August to 27 September 2025) failed: the gateway answered HTTP
599 to all five attempts over about six minutes. The run stopped with the error body quoted, and running that
range again worked.
