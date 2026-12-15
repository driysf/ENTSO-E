# 0004: Our own ENTSO-E client, landing raw responses first

- Status: accepted; the client is **unverified** (see below)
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
([ADR 0006](0006-bronze-writes.md)). Revisions made after 7 days are only picked up by a manual backfill.

## Unverified
The client was built without an API token, against XML written by hand. Before it counts as done, record real
responses in `tests/fixtures/entsoe/` and confirm:

- [ ] the query parameters of the three datasets
- [ ] that load and generation are published for all seven zones
- [ ] that A03 omits repeated points as described, including in load and generation
- [ ] the shape and HTTP status of "no matching data" and of a rejected token
- [ ] whether prices contain more than one auction sequence for the same hour
- [ ] the real rate limit (reported as 400 requests per minute) and what happens beyond it
