"""The sidebar filters, shared by the pages and kept across them in the session."""

from dataclasses import dataclass
from datetime import date, timedelta

import streamlit as st

from eurogrid_dashboard import theme

PRESETS = {"Last 7 days": 7, "Last 30 days": 30, "Custom": None}
PERIOD, CUSTOM, ALL_ZONES, ZONES = "period", "custom_days", "all_zones", "zones"
KEYS = (PERIOD, CUSTOM, ALL_ZONES, ZONES)


@dataclass(frozen=True)
class Filters:
    """What the user chose. Days are Rome days, both included."""

    start: date
    end: date
    zones: tuple[str, ...]

    @property
    def days(self) -> int:
        """How many days the period has."""
        return (self.end - self.start).days + 1

    def previous(self) -> "Filters":
        """The period of the same length just before."""
        return Filters(
            self.start - timedelta(days=self.days), self.start - timedelta(days=1), self.zones
        )


def preset_days(preset: str, today: date) -> tuple[date, date]:
    """A preset ends tomorrow, so that it shows tomorrow's prices."""
    length = PRESETS[preset] or 7
    return today - timedelta(days=length - 2), today + timedelta(days=1)


def keep() -> None:
    """Keep the filters while a page does not draw them (the Overview): Streamlit forgets the
    value of a widget that is not drawn, unless it is set again."""
    for key in KEYS:
        if key in st.session_state:
            st.session_state[key] = st.session_state[key]


def sidebar(today: date) -> None:
    """Draw the filters. The app calls it before every page but the Overview."""
    state = st.session_state
    state.setdefault(CUSTOM, preset_days("Last 30 days", today))
    state.setdefault(ALL_ZONES, True)
    state.setdefault(ZONES, [theme.ZONES[0]])
    with st.sidebar:
        st.markdown("**Filters**")
        preset = st.radio("Period", list(PRESETS), key=PERIOD, horizontal=True)
        if preset == "Custom":
            st.date_input("Days (Rome time)", max_value=today + timedelta(days=1), key=CUSTOM)
        if st.toggle("All zones", key=ALL_ZONES):
            st.caption(", ".join(theme.zone_name(zone) for zone in theme.ZONES))
        else:
            st.multiselect(
                "Zones",
                theme.ZONES,
                format_func=theme.zone_name,
                key=ZONES,
                placeholder="Choose zones",
            )


def current(today: date) -> Filters:
    """The filters of the session, or the defaults on a page that runs alone (as in tests)."""
    state = st.session_state
    preset = state.get(PERIOD, "Last 7 days")
    start, end = preset_days(preset, today)
    custom = state.get(CUSTOM)
    if preset == "Custom" and isinstance(custom, tuple | list) and len(custom) == 2:
        start, end = custom[0], custom[1]
    chosen = None if state.get(ALL_ZONES, True) else state.get(ZONES, [])
    zones = tuple(zone for zone in theme.ZONES if chosen is None or zone in chosen)
    return Filters(start, end, zones)
