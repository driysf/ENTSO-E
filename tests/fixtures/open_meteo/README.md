# Open-Meteo fixtures

Real responses recorded on 2026-12-14 for the three points of IT_SOUTH, with the parameters that
`OpenMeteoClient` sends (except `error.json`, an invalid request).

| File | Content |
|---|---|
| `observed.json` | ERA5, 2026-12-01: complete |
| `observed_not_published.json` | ERA5, 2026-12-12: every value is null, two days after the fact |
| `observed_range.json` | ERA5, 2026-12-07 to 2026-12-10: the last two days are null |
| `forecast.json` | Past forecasts for 2026-12-01, lead 1 and 2 |
| `error.json` | HTTP 400 for an unknown variable |

Weather data by [Open-Meteo.com](https://open-meteo.com/), CC BY 4.0.
