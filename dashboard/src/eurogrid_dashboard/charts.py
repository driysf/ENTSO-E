"""Plotly charts. Times are shown in Rome time, with UTC in the tooltip.

Colors are the validated reference palette of the dataviz method, on a white surface (ADR 0014).
"""

from collections.abc import Sequence

import pandas as pd
import plotly.graph_objects as go

# Categorical slots, in their validated order. A zone keeps its slot whatever is selected.
SERIES = ("#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647")
# Status colors, never used for series. The legend names them, so color is not alone.
STATUS = {"ok": "#0aac23", "offset": "#fbb315", "drifting": "#f18a59", "local_time": "#dc3c3d"}
TEXT, GRID = "#666666", "#e5e5e5"
TIME = "%d %b %Y %H:%M"


def colors(names: Sequence[str]) -> dict[str, str]:
    """A slot per name, in order. More names than slots must be folded or split first."""
    if len(names) > len(SERIES):
        raise ValueError(f"At most {len(SERIES)} series can have their own color")
    return dict(zip(names, SERIES, strict=False))


def utc_text(frame: pd.DataFrame) -> pd.Series:
    """The UTC time of each row, for the tooltip."""
    return pd.to_datetime(frame["ts_utc"], utc=True).dt.strftime("%H:%M UTC")


def lines(
    frame: pd.DataFrame, value: str, unit: str, palette: dict[str, str], digits: int = 1
) -> go.Figure:
    """One line per zone over Rome time."""
    figure = go.Figure()
    for zone, color in palette.items():
        rows = frame[frame["zone"] == zone]
        if rows.empty:
            continue
        figure.add_scatter(
            x=rows["ts_local"],
            y=rows[value],
            name=zone,
            mode="lines",
            line={"color": color, "width": 2},
            customdata=utc_text(rows),
            hovertemplate=(
                f"<b>{zone}</b><br>%{{x|{TIME}}} Rome (%{{customdata}})"
                f"<br>%{{y:,.{digits}f}} {unit}<extra></extra>"
            ),
        )
    return _layout(figure, unit)


def scatter(frame: pd.DataFrame, x: str, y: str, x_unit: str, y_unit: str) -> go.Figure:
    """Generation against the weather, one dot per hour."""
    rows = frame.dropna(subset=[x, y])
    figure = go.Figure(
        go.Scatter(
            x=rows[x],
            y=rows[y],
            mode="markers",
            marker={"color": SERIES[0], "size": 8, "opacity": 0.6, "line": {"width": 0}},
            customdata=list(zip(rows["ts_local"].dt.strftime(TIME), utc_text(rows), strict=True)),
            hovertemplate=(
                "%{customdata[0]} Rome (%{customdata[1]})"
                f"<br>%{{x:,.1f}} {x_unit}<br>%{{y:,.0f}} {y_unit}<extra></extra>"
            ),
        )
    )
    figure.update_xaxes(title_text=x_unit)
    return _layout(figure, y_unit, crosshair=False)


def status_bars(frame: pd.DataFrame) -> go.Figure:
    """Devices per clock status and UTC day, stacked."""
    figure = go.Figure()
    for status, color in STATUS.items():
        rows = frame[frame["clock_status"] == status]
        figure.add_bar(
            x=rows["day"],
            y=rows["devices"],
            name=status,
            marker={"color": color, "line": {"color": "#ffffff", "width": 2}},
            hovertemplate=f"<b>{status}</b><br>%{{x|%d %b %Y}} (UTC day)<br>%{{y:,}} devices"
            "<extra></extra>",
        )
    figure.update_layout(barmode="stack")
    figure.update_xaxes(dtick=86_400_000, tickformat="%d %b")
    return _layout(figure, "devices", crosshair=False)


def _layout(figure: go.Figure, unit: str, crosshair: bool = True) -> go.Figure:
    figure.update_layout(
        template="plotly_white",
        height=340,
        margin={"l": 10, "r": 10, "t": 10, "b": 10},
        font={"color": TEXT},
        hovermode="closest",
        legend={"orientation": "h", "y": -0.15},
        showlegend=len(figure.data) > 1,
    )
    figure.update_yaxes(title_text=unit, gridcolor=GRID, zeroline=False)
    figure.update_xaxes(gridcolor=GRID, showspikes=crosshair, spikemode="across", spikethickness=1)
    return figure
