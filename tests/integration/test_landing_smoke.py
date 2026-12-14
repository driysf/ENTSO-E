"""Prove that ingestion can use the raw bucket, and only that bucket."""

import os
from datetime import UTC, date, datetime

import pytest
from eurogrid_ingestion.entsoe.landing import LandingArea
from eurogrid_ingestion.entsoe.models import DocumentType, RawResponse
from eurogrid_ingestion.entsoe.zones import Zone
from pyarrow import fs

pytestmark = pytest.mark.integration

DAY = date(1999, 1, 1)  # older than any real data


@pytest.fixture
def filesystem() -> fs.FileSystem:
    return fs.S3FileSystem(
        access_key=os.environ["RAW_S3_ACCESS_KEY"],
        secret_key=os.environ["RAW_S3_SECRET_KEY"],
        endpoint_override=os.environ["RAW_S3_ENDPOINT"],
        region="local",
    )


def test_raw_responses_round_trip(filesystem: fs.FileSystem) -> None:
    raw = RawResponse(
        document_type=DocumentType.ACTUAL_LOAD,
        zone=Zone.IT_NORTH,
        day=DAY,
        params={"documentType": "A65"},
        fetched_at=datetime.now(UTC),
        body=b"<smoke/>",
    )
    landing = LandingArea.from_env()
    try:
        landing.save(raw)
        assert landing.latest(raw.document_type, raw.zone, DAY) == raw
    finally:
        filesystem.delete_dir(f"raw/entsoe/A65/IT_NORTH/{DAY.isoformat()}")


def test_the_ingestion_key_cannot_touch_the_iceberg_bucket(filesystem: fs.FileSystem) -> None:
    with pytest.raises(OSError, match=r"(?i)access.?denied"):
        filesystem.get_file_info(fs.FileSelector("lakehouse"))
    with (
        pytest.raises(OSError, match=r"(?i)access.?denied"),
        filesystem.open_output_stream("lakehouse/intruder") as stream,
    ):
        stream.write(b"x")
