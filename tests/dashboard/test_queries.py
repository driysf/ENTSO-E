"""The dashboard's SQL on the small lakehouse (conftest.py)."""

from datetime import date

import duckdb
import pandas as pd
import pytest
from eurogrid_dashboard import queries, theme
from eurogrid_dashboard.lakehouse import query

TODAY, TOMORROW = date(2026, 3, 30), date(2026, 3, 31)


def run(connection: duckdb.DuckDBPyConnection, built: queries.Query) -> pd.DataFrame:
    return query(connection, built[0], *built[1])


@pytest.mark.parametrize(
    ("days", "series", "expected"),
    [(7, 7, "hour"), (30, 7, "3 hours"), (30, 1, "hour"), (90, 8, "6 hours"), (365, 8, "day")],
)
def test_long_periods_are_resampled_to_at_most_5000_points(
    days: int, series: int, expected: str
) -> None:
    step = queries.grain(days, series)

    assert step.label == expected
    assert series * days * 24 / step.hours <= queries.MAX_POINTS


def test_quarter_hours_are_kept_while_they_fit() -> None:
    assert queries.grain(14, 2, finest=queries.QUARTER).label == "15 minutes"
    assert queries.grain(30, 2, finest=queries.QUARTER).label == "hour"


def test_the_latest_hour_of_each_source(connection: duckdb.DuckDBPyConnection) -> None:
    latest = run(connection, queries.latest()).iloc[0]

    assert latest["prices"] == pd.Timestamp("2026-03-31 21:00", tz="UTC")
    assert latest["load"] == pd.Timestamp("2026-03-29 21:00", tz="UTC")
    assert latest["weather"] == pd.Timestamp("2026-03-24 22:00", tz="UTC")


def test_italy_s_price_is_load_weighted_with_last_week_s_load_where_there_is_none_yet(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    prices = run(connection, queries.italy_prices(date(2026, 3, 29), TOMORROW))
    by_day = prices.groupby(prices["local_date"].dt.date)

    assert by_day["estimated_weights"].any().to_dict() == {
        date(2026, 3, 29): False,
        TODAY: True,
        TOMORROW: True,
    }
    assert by_day.size().to_dict()[date(2026, 3, 29)] == 23  # the clocks went forward
    hour = prices.iloc[0]
    assert hour["low"] <= hour["price"] <= hour["high"]
    assert (hour["cheapest_zone"], hour["zones"]) == ("IT_NORTH", 7)


def test_weights_are_the_zones_loads(connection: duckdb.DuckDBPyConnection) -> None:
    day = date(2026, 3, 28)
    hours = run(connection, queries.italy_prices(day, day))
    zones = query(
        connection,
        f"select ts_utc, price_eur_mwh, load_mw from {queries.ZONE_HOURLY} where local_date = ?",
        day,
    )
    expected = zones.groupby("ts_utc").apply(
        lambda rows: (rows["price_eur_mwh"] * rows["load_mw"]).sum() / rows["load_mw"].sum()
    )

    assert hours.set_index("ts_utc")["price"].round(6).to_dict() == expected.round(6).to_dict()


def test_italy_days_know_which_days_are_complete(connection: duckdb.DuckDBPyConnection) -> None:
    days = run(connection, queries.italy_days(date(2026, 3, 28), TOMORROW)).set_index("local_date")

    assert days["hours_in_day"].tolist() == [24, 23, 24, 24]
    assert days["hours_with_generation"].tolist() == [24, 23, 0, 0]
    assert 0 < days.loc[pd.Timestamp("2026-03-29"), "renewable_share"] < 1


def test_the_mix_folds_fuel_groups_and_averages_each_step(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    hourly = run(
        connection, queries.mix(date(2026, 3, 28), date(2026, 3, 28), theme.ZONES, queries.HOUR)
    )
    daily = run(
        connection,
        queries.mix(date(2026, 3, 28), date(2026, 3, 28), theme.ZONES, queries.GRAINS[4]),
    )

    assert set(hourly["fuel"]) == {"Wind", "Solar", "Hydro", "Gas", "Coal, oil and other"}
    assert hourly.groupby("fuel").size().max() == 24
    assert len(daily) == 5
    mean = hourly.groupby("fuel")["mw"].mean()
    assert daily.set_index("fuel")["mw"].round(6).to_dict() == mean.round(6).to_dict()


def test_zone_day_prices(connection: duckdb.DuckDBPyConnection) -> None:
    prices = run(connection, queries.zone_day_prices((TODAY, TOMORROW)))

    assert len(prices) == 14
    assert set(prices["hours"]) == {24}
