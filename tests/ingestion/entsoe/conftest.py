from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe.models import SOURCE, DocumentType
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.zones import Zone

FIXTURES = Path(__file__).parents[2] / "fixtures" / "entsoe" / "handwritten"

MakeRaw = Callable[[DocumentType, bytes], RawResponse]


@pytest.fixture
def xml() -> Callable[[str], bytes]:
    return lambda name: (FIXTURES / f"{name}.xml").read_bytes()


@pytest.fixture
def make_raw() -> MakeRaw:
    def make(document_type: DocumentType, body: bytes) -> RawResponse:
        return RawResponse(
            source=SOURCE,
            dataset=document_type.value,
            zone=Zone.IT_NORTH,
            days=DayRange.parse("2026-01-15"),
            params={"documentType": document_type.value},
            fetched_at=datetime(2026, 1, 16, 8, 30, tzinfo=UTC),
            body=body,
        )

    return make
