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
    change: str = ""  # for example "+4.2 EUR/MWh vs today"
    direction: Literal["up", "down", "flat", ""] = ""
    history: Sequence[float | None] = field(default_factory=list)
    note: str = ""  # a second line, for example why a value is missing


def direction(change: float | None, tolerance: float = 0.0) -> Literal["up", "down", "flat", ""]:
    """The arrow of a change."""
    if change is None or (isinstance(change, float) and math.isnan(change)):
        return ""
    if abs(change) <= tolerance:
        return "flat"
    return "up" if change > 0 else "down"


ARROWS = {"up": "▲", "down": "▼", "flat": "▶", "": ""}


def sparkline(values: Sequence[float | None]) -> str:
    """A small SVG line of the values; gaps stay gaps. Empty when there is nothing to draw."""
    known = [value for value in values if value is not None and not math.isnan(value)]
    if len(known) < 2:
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
    """The card as HTML; text is escaped."""
    arrow = ARROWS[card.direction]
    change = f"{arrow} {html.escape(card.change)}".strip()
    parts = [
        f'<div class="kpi-label">{html.escape(card.label)}</div>',
        _value(card.value),
        f'<div class="kpi-change">{change or "&nbsp;"}</div>',
        f'<div class="kpi-spark">{sparkline(card.history) or "&nbsp;"}</div>',
        f'<div class="kpi-period">{html.escape(card.period)}</div>',
    ]
    if card.note:
        parts.append(f'<div class="kpi-note">{html.escape(card.note)}</div>')
    return f'<div class="kpi">{"".join(parts)}</div>'


STYLE = f"""
<style>
.block-container {{ padding-top: 2.2rem; padding-bottom: 2rem; }}
.kpi {{ border: 1px solid {theme.BORDER}; border-radius: 8px; padding: 12px 16px 10px;
        min-height: 178px; background: {theme.SURFACE}; margin-bottom: 1rem; }}
.kpi-label {{ color: {theme.MUTED}; font-size: 0.85rem; font-weight: 600; }}
.kpi-value {{ color: {theme.TEXT}; font-size: 1.75rem; font-weight: 600; line-height: 1.3;
              white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.kpi-unit {{ font-size: 0.95rem; font-weight: 500; color: {theme.MUTED}; }}
.kpi-change {{ color: {theme.TEXT}; font-size: 0.85rem; }}
.kpi-spark {{ margin: 6px 0 2px; height: {SPARK_HEIGHT}px; }}
.kpi-period, .kpi-note {{ color: {theme.MUTED}; font-size: 0.78rem; }}
</style>
"""


def page(title: str, subtitle: str) -> None:
    """The page title and the shared style."""
    st.markdown(STYLE, unsafe_allow_html=True)
    st.title(title)
    st.caption(subtitle)


def cards(items: Sequence[Card], per_row: int = 3) -> None:
    """KPI cards, `per_row` to a row, so that values never need truncating."""
    for first in range(0, len(items), per_row):
        row = items[first : first + per_row]
        for column, card in zip(st.columns(per_row, gap="medium"), row, strict=False):
            column.markdown(card_html(card), unsafe_allow_html=True)


def chart(
    title: str,
    caption: str,
    figure: go.Figure,
    table: pd.DataFrame | None = None,
    key: str | None = None,
) -> None:
    """A chart with its title, how to read it, and its numbers in a table beneath."""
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
