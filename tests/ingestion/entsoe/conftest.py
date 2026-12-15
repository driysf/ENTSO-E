"""ENTSO-E fixtures (ADR 0004).

- `generated/`: real responses with generated values, made by `generate.py`
- `errors/`: real error answers, which hold no market data
- `handwritten/`: only what the API never produced, such as a curve that does not repeat points
- `recorded/`: real responses, git-ignored, for the optional `make test-recorded`
"""

from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe.models import SOURCE, DocumentType
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.zones import Zone

FIXTURES = Path(__file__).parents[2] / "fixtures" / "entsoe"
HANDWRITTEN = FIXTURES / "handwritten"
GENERATED = FIXTURES / "generated"
ERRORS = FIXTURES / "errors"
FETCHED_AT = datetime(2026, 1, 16, 8, 30, tzinfo=UTC)

MakeRaw = Callable[[DocumentType, bytes], RawResponse]


def raw_response(
    document_type: DocumentType, body: bytes, days: DayRange, zone: Zone = Zone.IT_NORTH
) -> RawResponse:
    return RawResponse(
        source=SOURCE,
        dataset=document_type.value,
        zone=zone,
        days=days,
        params={"documentType": document_type.value},
        fetched_at=FETCHED_AT,
        body=body,
    )


@pytest.fixture
def xml() -> Callable[[str], bytes]:
    """A hand-written response."""
    return lambda name: (HANDWRITTEN / f"{name}.xml").read_bytes()


@pytest.fixture
def error_body() -> Callable[[str], bytes]:
    """A real error answer."""
    return lambda name: next(ERRORS.glob(f"{name}.*")).read_bytes()


@pytest.fixture
def make_raw() -> MakeRaw:
    """A response for 2026-01-15, the day of the hand-written fixtures."""
    return lambda document_type, body: raw_response(
        document_type, body, DayRange.parse("2026-01-15")
    )
