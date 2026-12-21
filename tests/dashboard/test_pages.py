"""Every page renders on the small lakehouse, through the app with its sidebar."""

from pathlib import Path

import pytest
from eurogrid_dashboard.views import PAGES
from streamlit.testing.v1 import AppTest

from tests.dashboard.conftest import make_lakehouse

APP = str(PAGES.parent / "app.py")


def open_app(lakehouse: Path, monkeypatch: pytest.MonkeyPatch) -> AppTest:
    """The app itself, with its navigation: it opens on the Overview."""
    monkeypatch.setenv("DASHBOARD_LAKEHOUSE_FILE", str(lakehouse))
    return AppTest.from_file(APP, default_timeout=60).run()


PAGE = """
import runpy
from eurogrid_dashboard import clock, filters

filters.sidebar(clock.today())
runpy.run_path({path!r}, run_name="__main__")
"""


def open_page(lakehouse: Path, monkeypatch: pytest.MonkeyPatch, page: str) -> AppTest:
    """A page with the sidebar, as app.py runs it; AppTest's switch_page would skip the sidebar."""
    monkeypatch.setenv("DASHBOARD_LAKEHOUSE_FILE", str(lakehouse))
    return AppTest.from_string(
        PAGE.format(path=str(PAGES / f"{page}.py")), default_timeout=60
    ).run()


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


def test_the_market_page_shows_its_kpis_and_five_charts(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_page(lakehouse_file, monkeypatch, "market")

    assert not app.exception
    assert not app.error, [error.value for error in app.error]
    page = texts(app)
    for label in ("Mean price", "Dearest hour", "Hours with split zones", "Renewable share"):
        assert label in page
    assert "Data up to: prices 01 Apr 2026 00:00 Rome time (22:00 UTC)" in page
    assert len(app.get("plotly_chart")) == 5
    # Sicily is dearer than the rest from 17:00 to 20:00: 28 of the 167 hours split the zones.
    assert "16.8%" in page


def test_the_market_heatmap_follows_its_zone_and_one_zone_has_no_spread(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_page(lakehouse_file, monkeypatch, "market")
    app.sidebar.toggle(key="all_zones").set_value(False).run()
    app.sidebar.multiselect(key="zones").set_value(["IT_SICILY"]).run()
    app.selectbox(key="market_heatmap_zone").set_value("IT_SICILY").run()

    assert not app.exception and not app.error
    page = texts(app)
    assert "Price by hour of day and date, Sicily" in page
    assert "The zonal spread needs two zones or more" in page
    assert len(app.get("plotly_chart")) == 4


def test_the_market_page_without_zones_asks_for_one(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_page(lakehouse_file, monkeypatch, "market")
    app.sidebar.toggle(key="all_zones").set_value(False).run()
    app.sidebar.multiselect(key="zones").set_value([]).run()

    assert not app.exception
    assert "No zone selected" in texts(app)
    assert not app.get("plotly_chart")


def test_a_long_custom_period_is_resampled_and_still_renders(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import date

    period = (date(2025, 1, 1), date(2026, 3, 31))  # 455 days: weekly heatmap, daily steps
    app = open_page(lakehouse_file, monkeypatch, "market")
    app.sidebar.radio(key="period").set_value("Custom").run()
    app.sidebar.date_input(key="custom_days").set_value(period).run()

    assert not app.exception and not app.error
    assert "Price by hour of day and week, Italy" in texts(app)
    assert len(app.get("plotly_chart")) == 5


def test_the_renewables_page_draws_the_curves_from_the_days_era5_covers(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_page(lakehouse_file, monkeypatch, "renewables")

    assert not app.exception
    assert not app.error, [error.value for error in app.error]
    page = texts(app)
    for label in ("Wind generation", "Solar generation", "Wind and solar share"):
        assert label in page
    assert "Last observed weather" in page and "5 d 18 h ago" in page
    # The period (25 to 31 Mar) starts after ERA5 ends (24 Mar), so the curves take 30 days to it.
    assert "Wind output against wind speed, South, 23 Feb to 24 Mar" in page
    assert "ERA5 does not cover the chosen period yet" in page
    assert len(app.get("plotly_chart")) == 3


def figure_with(app: AppTest, text: str) -> str:
    [spec] = [chart.proto.spec for chart in app.get("plotly_chart") if text in chart.proto.spec]
    return str(spec)


def test_before_era5_reaches_the_period_the_weather_is_all_forecast_and_unshaded(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_page(lakehouse_file, monkeypatch, "renewables")
    app.radio(key="renewables_kind").set_value("solar").run()

    assert not app.exception and not app.error
    assert "All of it is the forecast (dashed)" in texts(app)
    spec = figure_with(app, "Radiation, forecast")
    assert "Last ERA5 observation" not in spec and '"text":"now"' in spec


def test_where_era5_ends_inside_the_period_a_line_marks_it_and_the_rest_is_shaded(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_page(lakehouse_file, monkeypatch, "renewables")
    app.sidebar.radio(key="period").set_value("Last 30 days").run()

    assert not app.exception and not app.error
    assert "shaded after the last ERA5 observation" in texts(app)
    spec = figure_with(app, "Wind speed, forecast")
    assert "Last ERA5 observation" in spec and '"type":"rect"' in spec


def test_the_meter_fleet_page_shows_health_and_flows(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_page(lakehouse_file, monkeypatch, "meter_fleet")

    assert not app.exception
    assert not app.error, [error.value for error in app.error]
    page = texts(app)
    for label in ("Devices reporting", "Net import today", "Export share", "Clock-corrected"):
        assert label in page
    assert ">10<" in page  # ten meters with a verdict on the last day
    assert "Until 14:00 Rome" in page  # the last quarter-hour ends at 12:00 UTC
    assert len(app.get("plotly_chart")) == 5


def test_without_meter_tables_the_page_says_how_to_start_the_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lakehouse = make_lakehouse(tmp_path / "lakehouse.duckdb", meters=False)

    app = open_page(lakehouse, monkeypatch, "meter_fleet")

    assert not app.exception and not app.error
    assert "No meter tables yet. Start the stream with `make stream`." in texts(app)


def test_a_period_without_meter_data_is_an_empty_state(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import date

    app = open_page(lakehouse_file, monkeypatch, "meter_fleet")
    app.sidebar.radio(key="period").set_value("Custom").run()
    app.sidebar.date_input(key="custom_days").set_value((date(2026, 3, 1), date(2026, 3, 10))).run()

    assert not app.exception and not app.error
    assert "No meter data in this period" in texts(app)
    assert not app.get("plotly_chart")


def test_every_page_is_in_the_navigation() -> None:
    from eurogrid_dashboard.views import PAGES as views

    app = (views.parent / "app.py").read_text(encoding="utf-8")

    for view in views.glob("*.py"):
        if view.name != "__init__.py":
            assert f'"{view.name}"' in app


def test_with_only_a_few_hours_of_meters_the_charts_wait_for_enough_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_page(
        make_lakehouse(tmp_path / "l.duckdb", meter_hours=4), monkeypatch, "meter_fleet"
    )

    assert not app.exception and not app.error
    page = texts(app)
    assert "Not enough data yet: 4 h of the 24 h needed." in page  # the profile
    assert "Clock verdicts need a full UTC day." in page
    assert "Daily figures need a full day." in page
    assert len(app.get("plotly_chart")) == 1  # import and export only


def test_the_overview_hides_the_filters_and_keeps_them_for_the_other_pages(
    lakehouse_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = open_app(lakehouse_file, monkeypatch)

    assert not app.sidebar.radio and not app.sidebar.toggle
    assert "the sidebar filters" not in texts(app)
