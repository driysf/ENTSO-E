import json
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

from eurogrid_ingestion.entsoe.landing import LandingArea
from eurogrid_ingestion.entsoe.models import DocumentType, RawResponse
from eurogrid_ingestion.entsoe.zones import Zone

MakeRaw = Callable[[DocumentType, bytes], RawResponse]

LOAD = DocumentType.ACTUAL_LOAD
DAY = date(2026, 1, 15)


def test_response_is_stored_unmodified_with_its_parameters(
    landing: LandingArea, make_raw: MakeRaw, tmp_path: Path
) -> None:
    raw = make_raw(LOAD, b"\xef\xbb\xbf<any>\r\nbytes</any>\n")
    landing.save(raw)

    stored = tmp_path / "entsoe/A65/IT_NORTH/2026-01-15/20260116T083000000000Z"
    assert stored.with_suffix(".xml").read_bytes() == raw.body
    request = json.loads(stored.with_suffix(".json").read_text())
    assert request == {"params": {"documentType": "A65"}}
    assert landing.latest(LOAD, Zone.IT_NORTH, DAY) == raw


def test_a_revision_is_added_next_to_the_original(
    landing: LandingArea, make_raw: MakeRaw, tmp_path: Path
) -> None:
    original = make_raw(LOAD, b"<original/>")
    revision = replace(original, body=b"<r/>", fetched_at=datetime(2026, 1, 20, tzinfo=UTC))
    landing.save(revision)
    landing.save(original)

    assert landing.latest(LOAD, Zone.IT_NORTH, DAY) == revision
    assert len(list(tmp_path.rglob("*.xml"))) == 2


def test_an_interrupted_write_is_ignored(
    landing: LandingArea, make_raw: MakeRaw, tmp_path: Path
) -> None:
    landing.save(make_raw(LOAD, b"<x/>"))
    next(tmp_path.rglob("*.json")).unlink()

    assert landing.latest(LOAD, Zone.IT_NORTH, DAY) is None


def test_nothing_landed_yet(landing: LandingArea) -> None:
    assert landing.latest(LOAD, Zone.IT_NORTH, DAY) is None
