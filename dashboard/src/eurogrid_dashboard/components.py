"""The pieces every page is made of: KPI cards, chart blocks, banners and empty states."""

import html
import math
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from eurogrid_dashboard import theme
from eurogrid_dashboard.clock import rome
from eurogrid_dashboard.freshness import Source

CHART_CONFIG = {
    "displaylogo": False,
    "modeBarButtonsToRemove": ["select2d", "lasso2d", "autoScale2d"],
    "toImageButtonOptions": {"scale": 2},
}
SPARK_WIDTH, SPARK_HEIGHT = 160, 34


@dataclass(frozen=True)
class Card:
    """A KPI: its value, its change against the previous period, and its recent history."""

    label: str
    value: str
    period: str  # what the value covers, for example "20 Dec (latest complete day)"
    change: str = ""  # for example "+4.2 EUR/MWh vs today"; empty when there is no comparison
    direction: Literal["up", "down", "flat", ""] = ""
    history: Sequence[float | None] = field(default_factory=list)
    note: str = ""  # a second line, for example why a value is missing
    empty: bool = False  # no value: `value` says why, `note` what to do


def versus(change: str, against: str) -> str:
    """`+4.2 EUR/MWh vs today`, or nothing when there is no change to show."""
    return f"{change} {against}" if change and change != theme.NONE else ""


def direction(change: float | None, tolerance: float = 0.0) -> Literal["up", "down", "flat", ""]:
    """The arrow of a change."""
    if change is None or (isinstance(change, float) and math.isnan(change)):
        return ""
    if abs(change) <= tolerance:
        return "flat"
    return "up" if change > 0 else "down"


ARROWS = {"up": "▲", "down": "▼", "flat": "▶", "": ""}
MIN_SPARK_POINTS = 5  # fewer points make a line that suggests a trend it cannot show


def sparkline(values: Sequence[float | None]) -> str:
    """A small SVG line of the values; gaps stay gaps. Empty with fewer than 5 values."""
    known = [value for value in values if value is not None and not math.isnan(value)]
    if len(known) < MIN_SPARK_POINTS:
        return ""
    low, high = min(known), max(known)
    span = (high - low) or 1.0
    step = SPARK_WIDTH / (len(values) - 1)
    segments: list[list[str]] = []
    current: list[str] = []
    for index, value in enumerate(values):
        if value is None or math.isnan(value):
            if current:
                segments.append(current)
            current = []
            continue
        y = SPARK_HEIGHT - 3 - (value - low) / span * (SPARK_HEIGHT - 6)
        current.append(f"{index * step:.1f},{y:.1f}")
    if current:
        segments.append(current)
    lines = "".join(
        f'<polyline points="{" ".join(points)}" fill="none" stroke="{theme.SERIES[0]}" '
        'stroke-width="1.5" stroke-linejoin="round" stroke-linecap="round"/>'
        for points in segments
        if len(points) > 1
    )
    last = segments[-1][-1].split(",")
    dot = f'<circle cx="{last[0]}" cy="{last[1]}" r="2.5" fill="{theme.SERIES[0]}"/>'
    return (
        f'<svg width="100%" height="{SPARK_HEIGHT}" viewBox="0 0 {SPARK_WIDTH} {SPARK_HEIGHT}" '
        f'preserveAspectRatio="none" role="img" aria-label="trend">{lines}{dot}</svg>'
    )


def _value(text: str) -> str:
    """The number big, the unit or the rest of the words small: `187.9` `EUR/MWh`."""
    number, _, unit = text.partition(" ")
    if not unit or " " in unit:  # words, not a number and its unit
        return f'<div class="kpi-value">{html.escape(text)}</div>'
    return (
        f'<div class="kpi-value">{html.escape(number)} '
        f'<span class="kpi-unit">{html.escape(unit)}</span></div>'
    )


def card_html(card: Card) -> str:
    """The card as HTML; text is escaped. Lines with nothing to say are left out."""
    parts = [f'<div class="kpi-label">{html.escape(card.label)}</div>']
    if card.empty:
        parts.append(f'<div class="kpi-empty">{html.escape(card.value)}</div>')
    else:
        parts.append(_value(card.value))
        if card.change:
            arrow = ARROWS[card.direction]
            parts.append(
                f'<div class="kpi-change">{f"{arrow} {html.escape(card.change)}".strip()}</div>'
            )
        if spark := sparkline(card.history):
            parts.append(f'<div class="kpi-spark">{spark}</div>')
    footer = [f'<div class="kpi-period">{html.escape(card.period)}</div>'] if card.period else []
    if card.note:
        footer.append(f'<div class="kpi-note">{html.escape(card.note)}</div>')
    parts.append(f'<div class="kpi-footer">{"".join(footer)}</div>')
    return f'<div class="kpi">{"".join(parts)}</div>'


STYLE = f"""
<style>
.block-container {{ padding-top: 2.2rem; padding-bottom: 2rem; }}
.kpi-row {{ display: grid; gap: 1rem; margin-bottom: 1rem; }}
.kpi {{ border: 1px solid {theme.BORDER}; border-radius: 8px; padding: 12px 16px;
        background: {theme.SURFACE}; display: flex; flex-direction: column; min-width: 0; }}
.kpi-label {{ color: {theme.MUTED}; font-size: 0.85rem; font-weight: 600; }}
.kpi-value {{ color: {theme.TEXT}; font-size: 2.1rem; font-weight: 650; line-height: 1.2;
              margin: 2px 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.kpi-unit {{ font-size: 1rem; font-weight: 500; color: {theme.MUTED}; }}
.kpi-empty {{ color: {theme.MUTED}; font-size: 1.15rem; font-weight: 600; margin: 8px 0 4px; }}
.kpi-change {{ color: {theme.TEXT}; font-size: 0.85rem; }}
.kpi-spark {{ margin: 6px 0 0; height: {SPARK_HEIGHT}px; }}
.kpi-footer {{ margin-top: auto; padding-top: 6px; }}
.kpi-period, .kpi-note {{ color: {theme.MUTED}; font-size: 0.78rem; line-height: 1.35; }}
</style>
"""


def page(title: str, subtitle: str) -> None:
    """The page title and the shared style."""
    st.markdown(STYLE, unsafe_allow_html=True)
    st.title(title)
    st.caption(subtitle)


def cards(items: Sequence[Card], per_row: int = 3) -> None:
    """KPI cards in rows of `per_row`; the cards of a row share one height."""
    for first in range(0, len(items), per_row):
        row = "".join(card_html(card) for card in items[first : first + per_row])
        st.markdown(
            f'<div class="kpi-row" style="grid-template-columns: repeat({per_row}, 1fr)">'
            f"{row}</div>",
            unsafe_allow_html=True,
        )


def chart(
    title: str,
    caption: str,
    figure: go.Figure,
    table: pd.DataFrame | None = None,
    key: str | None = None,
) -> None:
    """A chart with its title (left out when the page wrote it), how to read it, and its numbers
    in a table beneath."""
    if title:
        st.markdown(f"#### {title}")
    st.caption(caption)
    st.plotly_chart(figure, width="stretch", config=CHART_CONFIG, key=key)
    if table is not None and not table.empty:
        with st.expander("Table"):
            st.dataframe(table, hide_index=True, width="stretch")


def banners(sources: Sequence[Source], now: datetime, names: Sequence[str]) -> None:
    """A warning for each of these sources that is later than its schedule allows."""
    for source in sources:
        if source.name in names and source.late:
            st.warning(source.describe(now), icon=":material/schedule:")


def data_up_to(sources: Sequence[Source], names: Sequence[str]) -> None:
    """How far the page's sources reach, in Rome time with UTC."""
    parts = [
        f"{source.name} {rome(source.reaches) if source.reaches else 'none yet'}"
        for source in sources
        if source.name in names
    ]
    if parts:
        st.caption("Data up to: " + "; ".join(parts) + ".")


def empty(message: str) -> None:
    """Why there is nothing to show, and what to do."""
    st.info(message, icon=":material/info:")


@contextmanager
def section(name: str) -> Iterator[None]:
    """Run part of a page; if it fails, say so and let the rest of the page render."""
    try:
        with st.spinner(f"Loading {name}…"):
            yield
    except Exception as error:  # a failed query must not take the whole page down
        st.error(f"Could not load {name}: {error}", icon=":material/error:")


def guarded(name: str, render: Callable[[], None]) -> None:
    """`section` for a function."""
    with section(name):
        render()
