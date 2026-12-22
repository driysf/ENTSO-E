# ENTSO-E fixtures

Day-ahead prices, actual load, the load forecast and generation are **not** on ENTSO-E's
[list of data available for free re-use](https://eepublicdownloads.entsoe.eu/clean-documents/mc-documents/transparency-platform/List_of_Data_available_for_reuse.pdf),
so this public repository does not contain real values (ADR 0004).

| Folder | In git | What it holds |
|---|---|---|
| `generated/` | yes | Real responses with every price and quantity replaced by a generated one. The documents, time series, periods, resolutions, positions and left-out points are real. |
| `errors/` | yes | Real error answers, which hold no market data: no matching data, a failed authentication, and a gateway timeout of the new platform (HTTP 599, JSON). |
| `handwritten/` | yes | Only what the API never sent us: a curve that does not repeat points, an auction sequence, a rejection other than authentication. The base for the malformed-response tests. |
| `recorded/` | **no** | Real responses for all seven zones and four datasets, for `make test-recorded`. |

To refresh them:

```bash
make record-entsoe    # needs ENTSOE_API_TOKEN in .env; writes recorded/
make test-recorded    # the parser on every recording
make entsoe-fixtures  # writes generated/ from recorded/
```

The recordings cover two recent days, the switch to quarter-hourly prices (28 September to 3 October
2025) and both changes of daylight saving time (30 March and 26 October 2025).
