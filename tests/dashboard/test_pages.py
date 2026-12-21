"""Every page renders on the small lakehouse, through the app with its sidebar."""

from pathlib import Path

import pytest
from eurogrid_dashboard.app import PAGES
from streamlit.testing.v1 import AppTest

from tests.dashboard.conftest import make_lakehouse

APP = str(PAGES.parent / "app.py")


def open_app(lakehouse: Path, monkeypatch: pytest.MonkeyPatch, page: str | None = None) -> AppTest:
    monkeypatch.setenv("DASHBOARD_LAKEHOUSE_FILE", str(lakehouse))
    app = AppTest.from_file(APP, default_timeout=60).run()
    if page is not None:
        app.switch_page(str(PAGES / f"{page}.py")).run()
    return app


def texts(app: AppTest) -> str:
    return " ".join(
        str(element.value)
        for kind in ("markdown", "caption", "info", "warning", "error")
        for element in getattr(app, kind)
    )


def test_the_overview_shows_its_cards_and_charts(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_app(lakehouse_file, monkeypatch)

    assert not app.exception
    assert not app.error, [error.value for error in app.error]
    page = texts(app)
    for label in (
        "Tomorrow&#x27;s price, Italy",
        "Renewable share",
        "Residual load peak",
        "Fleet energy today",
        "Data freshness",
        "Pipeline health",
    ):
        assert label in page
    assert "6 of 6 on time" in page
    assert "Sun 29 Mar (latest complete day)" in page
    assert "DAGSTER_GRAPHQL_URL is not set" in page
    assert len(app.get("plotly_chart")) == 3


def test_before_tomorrow_s_prices_the_overview_shows_today_s(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DASHBOARD_NOW", "2026-03-30T10:00:00+00:00")
    lakehouse = make_lakehouse(tmp_path / "lakehouse.duckdb", tomorrow=False)

    app = open_app(lakehouse, monkeypatch)

    page = texts(app)
    assert "Today&#x27;s price, Italy" in page
    assert "published about 14:00 UTC" in page
    assert "of 6 on time" in page and "Late:" not in page  # tomorrow is not due yet
    assert "Zone prices, Mon 30 Mar vs Sun 29 Mar" in page


def test_without_meter_tables_the_overview_still_renders(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_app(make_lakehouse(tmp_path / "lakehouse.duckdb", meters=False), monkeypatch)

    assert not app.exception and not app.error
    assert "No meter tables yet" in texts(app)
