import json
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.open_meteo.locations import POINTS
from eurogrid_ingestion.open_meteo.models import WeatherDataset
from eurogrid_ingestion.open_meteo.parser import (
    OpenMeteoParseError,
    parse_forecast,
    parse_observed,
)
from eurogrid_ingestion.zones import Zone

Recorded = Callable[[str], bytes]
MakeRaw = Callable[[WeatherDataset, bytes, str], RawResponse]

OBSERVED, FORECAST = WeatherDataset.OBSERVED, WeatherDataset.FORECAST
DAY = "2026-12-01"
NOT_PUBLISHED_DAY = "2026-12-12"


def test_a_day_has_24_hours_for_each_requested_point(recorded: Recorded, make_raw: MakeRaw) -> None:
    rows = parse_observed(make_raw(OBSERVED, recorded("observed"), DAY)).rows

    first = datetime(2026, 12, 1, tzinfo=UTC)
    assert [(row.latitude, row.longitude, row.ts_utc) for row in rows] == [
        (*point, first + timedelta(hours=hour))
        for point in POINTS[Zone.IT_SOUTH]
        for hour in range(24)
    ]


def test_values_land_in_the_right_fields(recorded: Recorded, make_raw: MakeRaw) -> None:
    body = recorded("observed")
    noon = parse_observed(make_raw(OBSERVED, body, DAY)).rows[12]

    hourly = json.loads(body)[0]["hourly"]
    assert noon.temperature_c == hourly["temperature_2m"][12]
    assert noon.wind_speed_10m_ms == hourly["wind_speed_10m"][12]
    assert noon.wind_speed_100m_ms == hourly["wind_speed_100m"][12]
    assert noon.shortwave_radiation_wm2 == hourly["shortwave_radiation"][12]
    assert noon.cloud_cover_pct == hourly["cloud_cover"][12]


def test_lead_times_are_kept_apart(recorded: Recorded, make_raw: MakeRaw) -> None:
    body = recorded("forecast")
    rows = parse_forecast(make_raw(FORECAST, body, DAY)).rows

    hourly = json.loads(body)[0]["hourly"]
    assert len(rows) == 2 * 3 * 24
    for lead_days in (1, 2):
        row = next(row for row in rows if row.lead_days == lead_days and row.ts_utc.hour == 12)
        assert row.wind_speed_100m_ms == hourly[f"wind_speed_100m_previous_day{lead_days}"][12]


def test_days_not_published_yet_give_a_warning_and_no_rows(
    recorded: Recorded, make_raw: MakeRaw, caplog: pytest.LogCaptureFixture
) -> None:
    raw = make_raw(OBSERVED, recorded("observed_not_published"), NOT_PUBLISHED_DAY)

    parsed = parse_observed(raw)

    assert parsed.rows == []
    assert parsed.dropped_hours == {date(2026, 12, 12): 72}
    assert "weather_observed IT_SOUTH: dropped hours" in caplog.text
    assert "2026-12-12: 72" in caplog.text


def test_a_range_can_end_with_days_not_published_yet(recorded: Recorded, make_raw: MakeRaw) -> None:
    raw = make_raw(OBSERVED, recorded("observed_range"), "2026-12-07_2026-12-10")

    parsed = parse_observed(raw)

    assert {row.ts_utc.date() for row in parsed.rows} == {date(2026, 12, 7), date(2026, 12, 8)}
    assert len(parsed.rows) == 2 * 72
    assert parsed.dropped_hours == {date(2026, 12, 9): 72, date(2026, 12, 10): 72}


def test_only_complete_hours_give_rows(recorded: Recorded, make_raw: MakeRaw) -> None:
    payload = json.loads(recorded("observed"))
    payload[0]["hourly"]["cloud_cover"][5] = None

    parsed = parse_observed(make_raw(OBSERVED, json.dumps(payload).encode(), DAY))

    assert len(parsed.rows) == 3 * 24 - 1
    assert parsed.rows[5].ts_utc.hour == 6
    assert parsed.dropped_hours == {date(2026, 12, 1): 1}


def _drop_location(payload: list[dict[str, Any]]) -> None:
    payload.pop()


def _change_unit(payload: list[dict[str, Any]]) -> None:
    payload[0]["hourly_units"]["wind_speed_10m"] = "km/h"


def _shift_timezone(payload: list[dict[str, Any]]) -> None:
    payload[0]["utc_offset_seconds"] = 3600


def _drop_variable(payload: list[dict[str, Any]]) -> None:
    del payload[0]["hourly"]["temperature_2m"]


def _drop_value(payload: list[dict[str, Any]]) -> None:
    payload[0]["hourly"]["temperature_2m"].pop()


def _write_text(payload: list[dict[str, Any]]) -> None:
    payload[0]["hourly"]["temperature_2m"][0] = "7.4"


@pytest.mark.parametrize(
    ("damage", "message"),
    [
        (_drop_location, "expected a list of 3 locations"),
        (_change_unit, "is in 'km/h', not 'm/s'"),
        (_shift_timezone, "not in UTC"),
        (_drop_variable, "unexpected structure"),
        (_drop_value, "does not have 24 values"),
        (_write_text, "invalid number"),
    ],
)
def test_malformed_responses_fail_loudly(
    recorded: Recorded,
    make_raw: MakeRaw,
    damage: Callable[[list[dict[str, Any]]], None],
    message: str,
) -> None:
    payload = json.loads(recorded("observed"))
    damage(payload)

    with pytest.raises(OpenMeteoParseError, match=message):
        parse_observed(make_raw(OBSERVED, json.dumps(payload).encode(), DAY))


def test_a_response_for_another_day_or_dataset_is_an_error(
    recorded: Recorded, make_raw: MakeRaw
) -> None:
    with pytest.raises(OpenMeteoParseError, match="do not cover the requested days"):
        parse_observed(make_raw(OBSERVED, recorded("observed"), NOT_PUBLISHED_DAY))
    with pytest.raises(OpenMeteoParseError, match="expected a weather_forecast"):
        parse_forecast(make_raw(OBSERVED, recorded("observed"), DAY))
    with pytest.raises(OpenMeteoParseError, match="invalid JSON"):
        parse_observed(make_raw(OBSERVED, b"<html>", DAY))
