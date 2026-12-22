"""The parser on real responses, which are not in git (ADR 0004). Run with `make test-recorded`.

`make record-entsoe` records every zone and dataset for recent days, the switch to quarter-hourly
prices and both changes of daylight saving time. Without the recordings, these tests are skipped.
"""

import json
from collections import Counter, defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from eurogrid_ingestion.days import DayRange
from eurogrid_ingestion.entsoe import parser
from eurogrid_ingestion.entsoe.models import DocumentType, Observation
from eurogrid_ingestion.landing import RawResponse
from eurogrid_ingestion.zones import Zone

from tests.ingestion.entsoe.conftest import FIXTURES, raw_response

pytestmark = pytest.mark.recorded

RECORDED = FIXTURES / "recorded"
RECORDINGS = sorted(RECORDED.glob("*.json")) if RECORDED.is_dir() else []
PARSE: dict[DocumentType, Callable[[RawResponse], Sequence[Observation]]] = {
    DocumentType.DAY_AHEAD_PRICES: parser.parse_prices,
    DocumentType.ACTUAL_LOAD: parser.parse_load,
    DocumentType.GENERATION_PER_TYPE: parser.parse_generation,
    DocumentType.LOAD_FORECAST: parser.parse_load_forecast,
}
# Datasets that share a document type differ by process type.
BY_PROCESS = {("A65", "A01"): DocumentType.LOAD_FORECAST}


def recording(meta_path: Path) -> tuple[int, RawResponse]:
    meta = json.loads(meta_path.read_text())
    params = meta["params"]
    code = params["documentType"]
    document_type = BY_PROCESS.get((code, params.get("processType")), DocumentType(code))
    zone = next(zone for zone in Zone if zone.value in params.values())
    first = datetime.strptime(params["periodStart"] + "+0000", "%Y%m%d%H%M%z").date()
    end = datetime.strptime(params["periodEnd"] + "+0000", "%Y%m%d%H%M%z").date()
    days = DayRange(first, end - timedelta(days=1))
    body = meta_path.with_suffix(".xml").read_bytes()
    return meta["status"], raw_response(document_type, body, days, zone)


@pytest.mark.parametrize("meta_path", RECORDINGS, ids=lambda path: path.stem)
def test_a_recording_parses_into_whole_utc_days(meta_path: Path) -> None:
    status, raw = recording(meta_path)
    parse = PARSE[DocumentType(raw.dataset)]
    if status != 200:
        with pytest.raises(parser.EntsoeParseError):
            parse(raw)
        return

    rows = parse(raw)
    if meta_path.stem.startswith("no_data"):
        assert rows == []
        return

    keys = Counter(
        (row.ts_utc, getattr(row, "production_type", None), getattr(row, "direction", None))
        for row in rows
    )
    assert set(keys.values()) == {1}, "a quarter-hour appears twice"
    by_day: dict[date, set[datetime]] = defaultdict(set)
    for row in rows:
        by_day[row.ts_utc.date()].add(row.ts_utc)
    assert set(by_day) == set(raw.days)
    for day, timestamps in by_day.items():
        start = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
        assert timestamps == {start + timedelta(minutes=15 * n) for n in range(96)}
