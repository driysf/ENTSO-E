"""Each page runs on the small lakehouse and says until when it has data."""

from pathlib import Path

import pytest
from eurogrid_dashboard.app import PAGES
from streamlit.testing.v1 import AppTest

from tests.dashboard.conftest import make_lakehouse


def run_page(name: str, lakehouse: Path, monkeypatch: pytest.MonkeyPatch) -> AppTest:
    monkeypatch.setenv("DASHBOARD_LAKEHOUSE_FILE", str(lakehouse))
    page = AppTest.from_file(str(PAGES / f"{name}.py"), default_timeout=30)
    return page.run()


@pytest.mark.parametrize(
    ("name", "freshness"),
    [
        ("market", "prices up to 31 Mar 2026 00:00 Rome time (22:00 UTC)"),
        ("renewables", "weather up to 30 Mar 2026 00:00 Rome time (22:00 UTC)"),
        ("meter_fleet", "energy up to 29 Mar 2026 00:15 Rome time (23:15 UTC)"),
    ],
)
def test_a_page_shows_its_charts_and_how_fresh_they_are(
    name: str, freshness: str, lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    page = run_page(name, lakehouse_file, monkeypatch)

    assert not page.exception
    assert any(freshness in caption.value for caption in page.caption)
    assert page.get("plotly_chart")


def test_the_meter_page_says_when_there_are_no_meters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lakehouse = make_lakehouse(tmp_path / "lakehouse.duckdb", meters=False)

    page = run_page("meter_fleet", lakehouse, monkeypatch)

    assert not page.exception
    assert "make stream" in page.info[0].value
