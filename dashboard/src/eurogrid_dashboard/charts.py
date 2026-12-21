"""Plotly figures in the dashboard's design system (theme.py).

Time runs in Rome time on the axis, and each tooltip also gives UTC. Colors, line widths and the
grid come from the theme; no figure sets its own.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from eurogrid_dashboard import theme

WHEN = "%{x|%a %d %b %Y, %H:%M} Rome · %{customdata[0]} UTC"
DAY = "%{x|%a %d %b %Y}"


def utc(frame: pd.DataFrame, column: str = "ts_utc") -> np.ndarray:
    """The UTC time of each row as text, as customdata[0]."""
    times = pd.to_datetime(frame[column], utc=True).dt.strftime("%H:%M")
    return np.array(times).reshape(-1, 1)


def _with(frame: pd.DataFrame, *columns: str) -> np.ndarray:
    """customdata: the UTC time, then these columns."""
    parts = [utc(frame)] + [
        np.array(frame[column], dtype=object).reshape(-1, 1) for column in columns
    ]
    return np.hstack(parts)


@dataclass(frozen=True)
class Line:
    """One line of a time chart."""

    column: str
    name: str
    color: str
    unit: str
    digits: int = 1
    dash: str = "solid"
    opacity: float = 1.0
    legend: bool = True


def _line(frame: pd.DataFrame, line: Line, x: str = "ts_local", daily: bool = False) -> go.Scatter:
    when = DAY if daily else WHEN
    return go.Scatter(
        x=frame[x],
        y=frame[line.column],
        name=line.name,
        mode="lines+markers" if daily else "lines",
        line={"color": line.color, "width": theme.LINE_WIDTH, "dash": line.dash},
        marker={"size": 7},
        opacity=line.opacity,
        customdata=None if daily else utc(frame),
        hovertemplate=f"<b>{line.name}</b><br>{when}<br>%{{y:,.{line.digits}f}} {line.unit}"
        "<extra></extra>",
        showlegend=line.legend,
        connectgaps=False,
    )


def lines(
    frame: pd.DataFrame,
    items: Sequence[Line],
    y_title: str,
    daily: bool = False,
    x: str = "ts_local",
) -> go.Figure:
    """Lines over time, one per item, all in one unit."""
    figure = go.Figure([_line(frame, item, x=x, daily=daily) for item in items])
    theme.layout(figure, y_title)
    return _day_axis(figure) if daily else theme.time_axis(figure)


def _day_axis(figure: go.Figure) -> go.Figure:
    """Whole days on the x axis: no hours, and no tick twice."""
    figure.update_xaxes(tickformat="%d %b", dtick=86_400_000)
    return figure


def zone_lines(
    frame: pd.DataFrame, value: str, unit: str, zones: Sequence[str], digits: int = 1
) -> go.Figure:
    """A line per zone, each in its zone's color."""
    figure = go.Figure()
    for zone in zones:
        rows = frame[frame["zone"] == zone]
        if not rows.empty:
            figure.add_trace(_line(rows, Line(value, zone, theme.ZONE_COLORS[zone], unit, digits)))
    return theme.time_axis(theme.layout(figure, unit))


def band_line(
    frame: pd.DataFrame,
    value: Line,
    low: str,
    high: str,
    band_name: str,
    hover_columns: Sequence[str] = (),
    hover_text: str = "",
) -> go.Figure:
    """A line with a shaded band from `low` to `high`, for example the cheapest to dearest zone."""
    customdata = _with(frame, *hover_columns)
    figure = go.Figure(
        [
            go.Scatter(
                x=frame["ts_local"],
                y=frame[high],
                mode="lines",
                line={"width": 0},
                hoverinfo="skip",
                showlegend=False,
            ),
            go.Scatter(
                x=frame["ts_local"],
                y=frame[low],
                mode="lines",
                line={"width": 0},
                fill="tonexty",
                fillcolor="rgba(64,64,64,0.18)",
                name=band_name,
                hoverinfo="skip",
            ),
            go.Scatter(
                x=frame["ts_local"],
                y=frame[value.column],
                name=value.name,
                mode="lines",
                line={"color": value.color, "width": theme.LINE_WIDTH, "dash": value.dash},
                customdata=customdata,
                hovertemplate=f"<b>{value.name}</b><br>{WHEN}<br>%{{y:,.{value.digits}f}} "
                f"{value.unit}{hover_text}<extra></extra>",
            ),
        ]
    )
    return theme.time_axis(theme.layout(figure, value.unit))


def area(
    frame: pd.DataFrame, value: Line, hover_columns: Sequence[str] = (), hover_text: str = ""
) -> go.Figure:
    """One series filled down to zero, for a quantity whose spikes are the story."""
    figure = go.Figure(
        go.Scatter(
            x=frame["ts_local"],
            y=frame[value.column],
            name=value.name,
            mode="lines",
            line={"color": value.color, "width": 1.5},
            fill="tozeroy",
            fillcolor=_tint(value.color),
            customdata=_with(frame, *hover_columns),
            hovertemplate=f"<b>{value.name}</b><br>{WHEN}<br>%{{y:,.{value.digits}f}} "
            f"{value.unit}{hover_text}<extra></extra>",
            connectgaps=False,
        )
    )
    theme.layout(figure, value.unit, height=300)
    figure.update_layout(showlegend=False)
    return theme.time_axis(figure)


def _tint(color: str, alpha: float = 0.25) -> str:
    """A hex color made translucent, for a fill under its own line."""
    red, green, blue = (int(color[index : index + 2], 16) for index in (1, 3, 5))
    return f"rgba({red},{green},{blue},{alpha})"


@dataclass(frozen=True)
class Panel:
    """One panel of a figure whose panels share the time axis."""

    title: str  # the y-axis title, with its unit
    lines: Sequence[Line]
    height: float = 1.0


@dataclass(frozen=True)
class Span:
    """A shaded stretch of time, for example the hours after ERA5 ends."""

    start: object
    end: object
    label: str = ""


def mark(figure: go.Figure, moment: object, label: str, dash: str = "dot") -> go.Figure:
    """A labelled vertical line through every panel, for example "now". `moment` is Rome time."""
    figure.add_shape(
        type="line",
        x0=moment,
        x1=moment,
        xref="x",
        y0=0,
        y1=1,
        yref="paper",
        line={"color": theme.TEXT, "width": 1, "dash": dash},
        layer="above",
    )
    figure.add_annotation(
        x=moment,
        y=1,
        xref="x",
        yref="paper",
        text=label,
        showarrow=False,
        xanchor="left",
        yanchor="bottom",
        font={"color": theme.TEXT, "size": 12},
    )
    return figure


def now_line(figure: go.Figure, now: datetime) -> go.Figure:
    """ "now" on a time axis in Rome time, for charts that reach into tomorrow."""
    return mark(figure, pd.Timestamp(now).tz_convert("Europe/Rome").tz_localize(None), "now")


@dataclass(frozen=True)
class Aligned:
    """Panels that share one time axis, instead of two y-axes on one chart."""

    panels: Sequence[Panel]
    spans: Sequence[Span] = field(default_factory=list)
    height: int = 460


def aligned(frame: pd.DataFrame, spec: Aligned) -> go.Figure:
    """Stacked panels with a shared, zoomable time axis."""
    total = sum(panel.height for panel in spec.panels)
    figure = make_subplots(
        rows=len(spec.panels),
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.06,
        row_heights=[panel.height / total for panel in spec.panels],
    )
    seen: set[str] = set()
    for row, panel in enumerate(spec.panels, start=1):
        for item in panel.lines:
            trace = _line(frame, item)
            trace.showlegend = item.legend and item.name not in seen
            seen.add(item.name)
            figure.add_trace(trace, row=row, col=1)
    for span in spec.spans:
        for row in range(1, len(spec.panels) + 1):  # shaded in every panel, labelled in the top one
            label = (
                {
                    "annotation_text": span.label,
                    "annotation_position": "top left",
                    "annotation_font": {"color": theme.MUTED, "size": 12},
                }
                if row == 1 and span.label
                else {}
            )
            figure.add_vrect(
                x0=span.start,
                x1=span.end,
                fillcolor="rgba(102,102,102,0.08)",
                line_width=0,
                row=row,
                col=1,
                **label,
            )
    theme.layout(figure, None, height=spec.height)
    figure.update_layout(hovermode="x unified", showlegend=True)
    figure.update_yaxes(gridcolor=theme.GRID, zeroline=False, tickformat=",")
    for row, panel in enumerate(spec.panels, start=1):  # after the layout, which clears titles
        figure.update_yaxes(title_text=panel.title, row=row, col=1)
    figure.update_xaxes(
        showspikes=True, spikemode="across", spikethickness=1, spikecolor=theme.MUTED
    )
    return theme.time_axis(figure)


def heatmap(frame: pd.DataFrame, unit: str, weekly: bool) -> go.Figure:
    """Hours of the day down, days (or weeks) across, one blue ramp for the price."""
    grid = frame.pivot_table(index="hour", columns="day", values="price", aggfunc="mean")
    grid = grid.reindex(range(24))
    columns = pd.to_datetime(grid.columns)
    figure = go.Figure(
        go.Heatmap(
            z=grid.to_numpy(),
            x=columns,
            y=[f"{hour:02d}:00" for hour in grid.index],
            colorscale=[
                [index / (len(theme.SEQUENTIAL) - 1), color]
                for index, color in enumerate(theme.SEQUENTIAL)
            ],
            colorbar={"title": {"text": unit, "side": "right"}, "thickness": 12, "tickformat": ","},
            xgap=1,
            ygap=1,
            hovertemplate=("Week of " if weekly else "")
            + "%{x|%a %d %b %Y}, %{y} Rome<br>%{z:,.1f} "
            + unit
            + "<extra></extra>",
        )
    )
    theme.layout(figure, "Hour of the day (Rome)", height=420)
    figure.update_xaxes(tickformat="%d %b" if weekly else "%a %d %b")
    figure.update_yaxes(autorange="reversed", showgrid=False, tickformat=None, dtick=3)
    return figure


def stacked_area(frame: pd.DataFrame, value: str, unit: str) -> go.Figure:
    """The fuels stacked bottom to top in the theme's order; the top edge is the total."""
    figure = go.Figure()
    wide = frame.pivot_table(
        index=["ts_local", "ts_utc"], columns="fuel", values=value, aggfunc="sum"
    )
    wide = wide.reset_index().sort_values("ts_local")
    for fuel in theme.FUELS:
        if fuel.label not in wide:
            continue
        figure.add_trace(
            go.Scatter(
                x=wide["ts_local"],
                y=wide[fuel.label].fillna(0),
                name=fuel.label,
                mode="lines",
                stackgroup="fuels",
                line={"width": 0.5, "color": theme.SURFACE},
                fillcolor=fuel.color,
                customdata=utc(wide),
                hovertemplate=f"<b>{fuel.label}</b><br>{WHEN}<br>%{{y:,.0f}} {unit}<extra></extra>",
            )
        )
    theme.layout(figure, unit)
    # The legend below, so the stack keeps the width; it reads from the top of the stack down.
    figure.update_layout(
        height=420,
        legend={"traceorder": "reversed", "y": -0.18, "yanchor": "top", "x": 0, "xanchor": "left"},
    )
    times = pd.to_datetime(wide["ts_local"])
    span = times.max() - times.min() if len(times) else pd.Timedelta(0)
    if span < pd.Timedelta(days=1.5):  # one day: its title gives the date, the axis the hours
        figure.update_xaxes(tickformat="%H:%M", dtick=3 * 3_600_000)
    else:
        theme.time_axis(figure)
        if span <= pd.Timedelta(days=10):
            figure.update_xaxes(dtick=86_400_000)
    figure.update_xaxes(tickangle=0)
    return figure


def scatter_with_median(
    points: pd.DataFrame,
    bins: pd.DataFrame,
    x: str,
    y: str,
    x_title: str,
    y_title: str,
    color: str,
    x_format: str = ",.1f",
    y_digits: int = 0,
) -> go.Figure:
    """Dots per hour, the median per bin as a line, and the bin's middle half as a band."""
    x_unit, y_unit = (
        title.rsplit(", ", 1)[1] if ", " in title else "" for title in (x_title, y_title)
    )
    figure = go.Figure(
        [
            go.Scattergl(
                x=points[x],
                y=points[y],
                mode="markers",
                name="An hour",
                marker={"color": color, "size": 5, "opacity": 0.28, "line": {"width": 0}},
                customdata=np.hstack(
                    [
                        utc(points),
                        np.array(
                            pd.to_datetime(points["ts_local"]).dt.strftime("%a %d %b %Y, %H:%M")
                        ).reshape(-1, 1),
                    ]
                ),
                hovertemplate="%{customdata[1]} Rome · %{customdata[0]} UTC"
                f"<br>%{{x:{x_format}}} "
                f"{x_unit}<br>%{{y:,.{y_digits}f}} {y_unit}<extra></extra>",
            ),
            go.Scatter(
                x=bins[x],
                y=bins["q3"],
                mode="lines",
                line={"width": 0},
                hoverinfo="skip",
                showlegend=False,
            ),
            go.Scatter(
                x=bins[x],
                y=bins["q1"],
                mode="lines",
                line={"width": 0},
                fill="tonexty",
                fillcolor="rgba(25,25,25,0.12)",
                name="Middle half",
                hoverinfo="skip",
            ),
            go.Scatter(
                x=bins[x],
                y=bins["median"],
                mode="lines+markers",
                name="Median",
                line={"color": theme.TEXT, "width": theme.LINE_WIDTH},
                marker={
                    "size": 8,
                    "color": theme.TEXT,
                    "line": {"color": theme.SURFACE, "width": 2},
                },
                customdata=np.array(bins[["hours", "q1", "q3"]]),
                hovertemplate=f"Bin around %{{x:{x_format}}} {x_unit}"
                f"<br>median %{{y:,.{y_digits}f}} "
                f"{y_unit}<br>middle half %{{customdata[1]:,.{y_digits}f}} to "
                f"%{{customdata[2]:,.{y_digits}f}}<br>%{{customdata[0]:,}} hours<extra></extra>",
            ),
        ]
    )
    theme.layout(figure, y_title, height=380)
    figure.update_xaxes(title_text=x_title, tickformat=x_format.lstrip(","))
    return figure


def dumbbell(
    frame: pd.DataFrame, first: str, second: str, names: tuple[str, str], unit: str
) -> go.Figure:
    """Two values per zone, joined: for example today's and tomorrow's price."""
    zones = [zone for zone in theme.ZONES if zone in set(frame["zone"])][::-1]
    rows = frame.set_index("zone").reindex(zones)
    names_y = [theme.zone_name(zone) for zone in zones]
    figure = go.Figure()
    for zone in zones:
        a, b = rows.loc[zone, first], rows.loc[zone, second]
        figure.add_trace(
            go.Scatter(
                x=[a, b],
                y=[theme.zone_name(zone)] * 2,
                mode="lines",
                line={"color": theme.BORDER, "width": 3},
                hoverinfo="skip",
                showlegend=False,
            )
        )
    for column, name, color, symbol in (
        (first, names[0], theme.MUTED, "circle-open"),
        (second, names[1], theme.SERIES[0], "circle"),
    ):
        figure.add_trace(
            go.Scatter(
                x=rows[column],
                y=names_y,
                customdata=np.array(zones).reshape(-1, 1),
                mode="markers",
                name=name,
                marker={
                    "color": color,
                    "size": 11,
                    "symbol": symbol,
                    "line": {"width": 2, "color": color},
                },
                hovertemplate=f"<b>%{{y}}</b> (%{{customdata[0]}})<br>{name}: %{{x:,.1f}} {unit}"
                "<extra></extra>",
            )
        )
    theme.layout(figure, None, height=340)
    figure.update_xaxes(title_text=unit, showgrid=True, gridcolor=theme.GRID, tickformat=",")
    figure.update_yaxes(showgrid=False)
    return figure


def status_bars(frame: pd.DataFrame) -> go.Figure:
    """Devices per clock verdict and UTC day, stacked, each verdict with its label and color."""
    figure = go.Figure()
    for status, color in theme.CLOCK_STATUS.items():
        rows = frame[frame["clock_status"] == status]
        label = theme.CLOCK_LABELS[status]
        figure.add_bar(
            x=rows["day"],
            y=rows["devices"],
            name=label,
            marker={"color": color, "line": {"color": theme.SURFACE, "width": 2}},
            hovertemplate=f"<b>{label}</b><br>{DAY} (UTC day)<br>%{{y:,}} devices<extra></extra>",
        )
    theme.layout(figure, "Devices")
    figure.update_layout(barmode="stack", bargap=0.35)
    return _day_axis(figure)


def mirrored(frame: pd.DataFrame, up: Line, down: Line, y_title: str) -> go.Figure:
    """One flow above zero and the opposite flow below, in one unit."""
    figure = go.Figure()
    for item, sign in ((up, 1), (down, -1)):
        figure.add_trace(
            go.Scatter(
                x=frame["ts_local"],
                y=sign * frame[item.column],
                name=item.name,
                mode="lines",
                line={"color": item.color, "width": 1},
                fill="tozeroy",
                fillcolor=item.color,
                opacity=0.85,
                customdata=_with(frame, item.column),
                hovertemplate=f"<b>{item.name}</b><br>{WHEN}"
                f"<br>%{{customdata[1]:,.{item.digits}f}} "
                f"{item.unit}<extra></extra>",
            )
        )
    theme.layout(figure, y_title)
    figure.update_yaxes(zeroline=True, zerolinecolor=theme.MUTED, zerolinewidth=1)
    return theme.time_axis(figure)


def profile(frame: pd.DataFrame, unit: str) -> go.Figure:
    """The mean per hour of the day, with the 10th to 90th percentile over the days."""
    frame = frame.set_index("hour").reindex(range(24)).reset_index()  # gaps where hours are missing
    hours = frame["hour"]
    figure = go.Figure(
        [
            go.Scatter(
                x=hours,
                y=frame["p90_kw"],
                mode="lines",
                line={"width": 0},
                hoverinfo="skip",
                showlegend=False,
            ),
            go.Scatter(
                x=hours,
                y=frame["p10_kw"],
                mode="lines",
                line={"width": 0},
                fill="tonexty",
                fillcolor="rgba(37,125,224,0.15)",
                name="10th to 90th percentile of the days",
                hoverinfo="skip",
            ),
            go.Scatter(
                x=hours,
                y=frame["mean_kw"],
                mode="lines+markers",
                name="Mean",
                line={"color": theme.SERIES[0], "width": theme.LINE_WIDTH},
                marker={"size": 6},
                customdata=np.array(frame[["p10_kw", "p90_kw", "days"]]),
                hovertemplate=f"%{{x:02d}}:00 to %{{x:02d}}:59 Rome<br>mean %{{y:,.1f}} {unit}<br>"
                f"10th to 90th percentile %{{customdata[0]:,.1f}} to %{{customdata[1]:,.1f}}<br>"
                "%{customdata[2]} days<extra></extra>",
            ),
        ]
    )
    theme.layout(figure, unit)
    figure.update_xaxes(title_text="Hour of the day (Rome)", dtick=3, range=[-0.3, 23.3])
    return figure


def day_bars(frame: pd.DataFrame, x: str, y: str, name: str, unit: str, color: str) -> go.Figure:
    """A bar per day."""
    figure = go.Figure(
        go.Bar(
            x=frame[x],
            y=frame[y],
            name=name,
            marker={"color": color},
            hovertemplate=f"<b>{name}</b><br>{DAY}<br>%{{y:,}} {unit}<extra></extra>",
        )
    )
    theme.layout(figure, unit)
    figure.update_yaxes(rangemode="tozero")
    return _day_axis(figure)
