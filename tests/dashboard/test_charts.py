"""The charts: Rome time on the axis, UTC in the tooltip, and colors that follow the zone."""

import pandas as pd
import pytest
from eurogrid_dashboard import charts

FRAME = pd.DataFrame(
    {
        "zone": ["IT_NORTH", "IT_NORTH", "IT_SOUTH"],
        "ts_utc": pd.to_datetime(
            ["2026-07-01 10:00", "2026-07-01 11:00", "2026-07-01 10:00"], utc=True
        ),
        "ts_local": pd.to_datetime(["2026-07-01 12:00", "2026-07-01 13:00", "2026-07-01 12:00"]),
        "price": [80.0, 90.0, 70.0],
        "wind_speed": [3.0, 5.0, None],
        "wind_mw": [100.0, 300.0, 50.0],
    }
)


def test_lines_show_rome_time_with_utc_in_the_tooltip() -> None:
    figure = charts.lines(FRAME, "price", "EUR/MWh", charts.colors(["IT_NORTH", "IT_SOUTH"]))

    north = figure.data[0]
    assert list(north.x) == list(FRAME["ts_local"][:2])
    assert list(north.customdata) == ["10:00 UTC", "11:00 UTC"]
    assert "Rome" in north.hovertemplate and "EUR/MWh" in north.hovertemplate


def test_a_zone_keeps_its_color_whatever_is_selected() -> None:
    palette = charts.colors(["IT_CENTRE_NORTH", "IT_NORTH", "IT_SOUTH"])

    only_south = charts.lines(FRAME, "price", "EUR/MWh", {"IT_SOUTH": palette["IT_SOUTH"]})

    assert only_south.data[0].line.color == charts.SERIES[2]
    assert not only_south.layout.showlegend


def test_more_zones_than_colors_are_refused() -> None:
    with pytest.raises(ValueError, match="At most 8"):
        charts.colors([f"zone {number}" for number in range(9)])


def test_scatter_leaves_out_hours_without_both_values() -> None:
    figure = charts.scatter(FRAME, "wind_speed", "wind_mw", "m/s", "MW")

    assert list(figure.data[0].x) == [3.0, 5.0]
    assert list(figure.data[0].customdata[0]) == ["01 Jul 2026 12:00", "10:00 UTC"]


def test_status_bars_use_the_status_colors_in_a_stack() -> None:
    statuses = pd.DataFrame(
        {"day": pd.to_datetime(["2026-07-01"]), "clock_status": ["ok"], "devices": [10]}
    )

    figure = charts.status_bars(statuses)

    assert [bar.name for bar in figure.data] == list(charts.STATUS)
    assert figure.data[0].marker.color == charts.STATUS["ok"]
    assert figure.layout.barmode == "stack"
