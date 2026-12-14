from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from eurogrid_ingestion.entsoe.landing import LandingArea
from eurogrid_ingestion.entsoe.models import DocumentType, RawResponse
from eurogrid_ingestion.entsoe.zones import Zone
from pyarrow import fs

FIXTURES = Path(__file__).parents[2] / "fixtures" / "entsoe" / "handwritten"

MakeRaw = Callable[[DocumentType, bytes], RawResponse]


@pytest.fixture
def xml() -> Callable[[str], bytes]:
    return lambda name: (FIXTURES / f"{name}.xml").read_bytes()


@pytest.fixture
def make_raw() -> MakeRaw:
    def make(document_type: DocumentType, body: bytes) -> RawResponse:
        return RawResponse(
            document_type=document_type,
            zone=Zone.IT_NORTH,
            day=date(2026, 1, 15),
            params={"documentType": document_type.value},
            fetched_at=datetime(2026, 1, 16, 8, 30, tzinfo=UTC),
            body=body,
        )

    return make


@pytest.fixture
def landing(tmp_path: Path) -> LandingArea:
    return LandingArea(fs.LocalFileSystem(), tmp_path.as_posix())
