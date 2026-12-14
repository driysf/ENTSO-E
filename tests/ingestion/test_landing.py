import json
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.landing import LandingArea, RawResponse
from eurogrid_ingestion.zones import Zone

DAY = date(2026, 1, 15)
RAW = RawResponse(
    source="entsoe",
    dataset="A65",
    zone=Zone.IT_NORTH,
    days=DayRange(DAY, DAY),
    params={"documentType": "A65"},
    fetched_at=datetime(2026, 1, 16, 8, 30, tzinfo=UTC),
    body=b"\xef\xbb\xbf<any>\r\nbytes</any>\n",
)


@pytest.mark.parametrize(
    ("source", "dataset", "suffix"),
    [("entsoe", "A65", ".xml"), ("open_meteo", "weather_observed", ".json")],
)
def test_response_is_stored_unmodified_with_its_parameters(
    landing: LandingArea, tmp_path: Path, source: str, dataset: str, suffix: str
) -> None:
    raw = replace(RAW, source=source, dataset=dataset)
    landing.save(raw)

    name = f"raw/{source}/{dataset}/IT_NORTH/2026-01-15/20260116T083000000000Z"
    assert (tmp_path / f"{name}{suffix}").read_bytes() == raw.body
    request = json.loads((tmp_path / f"{name}.request.json").read_text())
    assert request == {"params": {"documentType": "A65"}}
    assert landing.latest(source, dataset, Zone.IT_NORTH, [DAY]) == [(raw, {DAY})]


def test_a_revision_is_added_next_to_the_original(landing: LandingArea, tmp_path: Path) -> None:
    revision = replace(RAW, body=b"<r/>", fetched_at=datetime(2026, 1, 20, tzinfo=UTC))
    landing.save(revision)
    landing.save(RAW)

    assert landing.latest("entsoe", "A65", Zone.IT_NORTH, [DAY]) == [(revision, {DAY})]
    assert len(list(tmp_path.rglob("*.xml"))) == 2


def test_an_interrupted_write_is_ignored(landing: LandingArea, tmp_path: Path) -> None:
    landing.save(RAW)
    next(tmp_path.rglob("*.request.json")).unlink()

    assert landing.latest("entsoe", "A65", Zone.IT_NORTH, [DAY]) == []


def test_nothing_landed_yet(landing: LandingArea) -> None:
    assert landing.latest("entsoe", "A65", Zone.IT_NORTH, [DAY]) == []


def test_each_day_comes_from_the_newest_response_that_covers_it(
    landing: LandingArea, tmp_path: Path
) -> None:
    january = DayRange(date(2026, 1, 1), date(2026, 1, 31))
    first_load = replace(RAW, days=january, fetched_at=datetime(2026, 2, 1, tzinfo=UTC))
    correction = replace(RAW, fetched_at=datetime(2026, 2, 5, tzinfo=UTC))
    for raw in (first_load, correction, RAW):  # RAW is older than both
        landing.save(raw)

    wanted = [date(2026, 1, 14), DAY, date(2026, 1, 16), date(2026, 2, 1)]

    assert (tmp_path / "raw/entsoe/A65/IT_NORTH/2026-01-01_2026-01-31").is_dir()
    assert landing.latest("entsoe", "A65", Zone.IT_NORTH, wanted) == [
        (first_load, {date(2026, 1, 14), date(2026, 1, 16)}),
        (correction, {DAY}),
    ]
