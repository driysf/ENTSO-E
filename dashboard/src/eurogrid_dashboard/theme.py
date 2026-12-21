"""The dashboard's design system: colors, number formats and chart defaults.

See docs/dashboard-spec.md.

Every chart takes its colors and formats from here, so a zone, a fuel or a status looks the same
everywhere. The categorical colors are the validated reference palette of the dataviz method; the
fuel order was chosen with its validator so that neighbours in the stack stay apart with
colour-blindness. All are validated on a white surface, so the dashboard has a light theme only.
"""

import math
from collections.abc import Callable
from typing import NamedTuple

import plotly.graph_objects as go

SURFACE = "#ffffff"
TEXT = "#191919"
MUTED = "#666666"
GRID = "#ececec"
BORDER = "#dddddd"
FONT = "Source Sans Pro, Arial, sans-serif"

# North to south. A zone keeps its slot whatever is selected.
ZONES = (
    "IT_NORTH",
    "IT_CENTRE_NORTH",
    "IT_CENTRE_SOUTH",
    "IT_SOUTH",
    "IT_CALABRIA",
    "IT_SICILY",
    "IT_SARDINIA",
)
SERIES = ("#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647")
ZONE_COLORS = dict(zip(ZONES, SERIES, strict=False))
# What people call the zones; the codes stay in tables and tooltips.
ZONE_NAMES = {
    "IT_NORTH": "North",
    "IT_CENTRE_NORTH": "Centre-North",
    "IT_CENTRE_SOUTH": "Centre-South",
    "IT_SOUTH": "South",
    "IT_CALABRIA": "Calabria",
    "IT_SICILY": "Sicily",
    "IT_SARDINIA": "Sardinia",
}
ITALY = "Italy"


def zone_name(zone: str) -> str:
    """`South` for IT_SOUTH; Italy stays Italy."""
    return ZONE_NAMES.get(zone, zone)


def zones_text(zones: tuple[str, ...]) -> str:
    """`All zones`, or the zones' names."""
    if set(zones) == set(ZONES):
        return "All zones"
    return ", ".join(zone_name(zone) for zone in zones) or "No zone"


ITALY_COLOR = "#404040"


class Fuel(NamedTuple):
    """A fuel as the charts show it: several fuel groups of reference/production_types.csv."""

    key: str
    label: str
    color: str
    groups: tuple[str, ...]


# Bottom to top of a stack: fossil fuels first, the variable renewables on top.
FUELS = (
    Fuel("gas", "Gas", "#8c8c8c", ("gas",)),
    Fuel("fossil", "Coal, oil and other", "#8a4b14", ("coal", "oil", "other", "nuclear")),
    Fuel(
        "geothermal", "Geothermal and other renewable", "#f47230", ("geothermal", "other_renewable")
    ),
    Fuel("storage", "Storage output", "#6a4ce2", ("storage",)),
    Fuel("bio", "Bioenergy and waste", "#008a17", ("bioenergy", "waste")),
    Fuel("hydro", "Hydro", "#257de0", ("hydro",)),
    Fuel("wind", "Wind", "#0f9b9b", ("wind",)),
    Fuel("solar", "Solar", "#f2a600", ("solar",)),
)
FUEL_COLORS = {fuel.label: fuel.color for fuel in FUELS}
WIND, SOLAR = FUEL_COLORS["Wind"], FUEL_COLORS["Solar"]

# States only, never series. Labels go with them, so color is never alone.
GOOD, WARNING, SERIOUS, CRITICAL = "#0aac23", "#fbb315", "#f18a59", "#dc3c3d"
# Clock verdicts are categories, not alarms: colour-blind-safe categorical slots, each with a label.
CLOCK_STATUS = {
    "ok": SERIES[0],
    "offset": SERIES[1],
    "drifting": "#8a4b14",
    "local_time": "#8c8c8c",
}
CLOCK_LABELS = {
    "ok": "OK",
    "offset": "Fixed offset",
    "drifting": "Drifting",
    "local_time": "Local time, not UTC",
}

# One hue, light to dark, for magnitude.
SEQUENTIAL = ("#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e")

FORECAST_DASH = "dash"
FORECAST_OPACITY = 0.75
LINE_WIDTH = 2
NONE = "\u2013"  # an en dash, for a missing value


def eur_mwh(value: float | None) -> str:
    """For example `92.4 EUR/MWh`."""
    return NONE if value is None or math.isnan(value) else f"{value:,.1f} EUR/MWh"


def power(mw: float | None) -> str:
    """MW below 10,000, GW above: `8,412 MW`, `31.2 GW`."""
    if mw is None or math.isnan(mw):
        return NONE
    return f"{mw / 1000:,.1f} GW" if abs(mw) >= 10_000 else f"{mw:,.0f} MW"


def energy(mwh: float | None) -> str:
    """kWh below 1 MWh, GWh from 1,000 MWh: `640 kWh`, `12.3 MWh`, `4.1 GWh`."""
    if mwh is None or math.isnan(mwh):
        return NONE
    if abs(mwh) >= 1000:
        return f"{mwh / 1000:,.1f} GWh"
    if abs(mwh) < 1:
        return f"{mwh * 1000:,.0f} kWh"
    return f"{mwh:,.1f} MWh"


def share(fraction: float | None) -> str:
    """For example `41.3%`."""
    return NONE if fraction is None or math.isnan(fraction) else f"{100 * fraction:,.1f}%"


def points(change: float | None) -> str:
    """A change of a share, in percentage points: `+2.1 pp`."""
    if change is None or math.isnan(change):
        return NONE
    return ("+" if change >= 0 else "\u2212") + f"{abs(100 * change):,.1f} pp"


def count(value: float | None) -> str:
    """For example `1,001`."""
    return NONE if value is None or math.isnan(value) else f"{value:,.0f}"


MINUS = "\u2212"


def signed(change: float | None, format_: Callable[[float], str]) -> str:
    """A change in the value's own format, with its sign: `+4.2 EUR/MWh`, `\u22122.0 GW`."""
    if change is None or math.isnan(change):
        return ""
    return ("+" if change >= 0 else MINUS) + format_(abs(change))


def layout(figure: go.Figure, y_title: str | None, height: int = 360) -> go.Figure:
    """The shared look: a light horizontal grid, no other lines, the legend above the plot."""
    figure.update_layout(
        template="plotly_white",
        height=height,
        margin={"l": 8, "r": 8, "t": 30, "b": 8},
        font={"family": FONT, "color": MUTED, "size": 13},
        hoverlabel={"font": {"family": FONT, "color": TEXT}, "bgcolor": SURFACE},
        hovermode="closest",
        legend={"orientation": "h", "x": 0, "y": 1.02, "yanchor": "bottom", "title": None},
        showlegend=len(figure.data) > 1,
        plot_bgcolor=SURFACE,
        paper_bgcolor=SURFACE,
    )
    figure.update_yaxes(title_text=y_title, gridcolor=GRID, zeroline=False, tickformat=",")
    figure.update_xaxes(showgrid=False, zeroline=False, linecolor=BORDER)
    return figure


# Day-month dates, with hours only when the axis spans a few days. Thresholds in milliseconds.
TIME_TICKS = [
    {"dtickrange": [None, 86_399_999], "value": "%H:%M<br>%d %b"},
    {"dtickrange": [86_399_999, 604_800_000], "value": "%a %d %b"},
    {"dtickrange": [604_800_000, "M1"], "value": "%d %b"},
    {"dtickrange": ["M1", None], "value": "%b %Y"},
]


def time_axis(figure: go.Figure) -> go.Figure:
    """Rome-time axis labels in the day-month order."""
    figure.update_xaxes(tickformatstops=TIME_TICKS)
    return figure
