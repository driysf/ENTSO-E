"""The dashboard's entry script; `python -m eurogrid_dashboard.serve` runs it (see serve.py)."""

import streamlit as st

from eurogrid_dashboard import clock, filters
from eurogrid_dashboard.views import OVERVIEW, PAGES

st.set_page_config(page_title="eurogrid", page_icon="⚡", layout="wide")
navigation = st.navigation(
    [
        st.Page(PAGES / "overview.py", title=OVERVIEW, icon=":material/dashboard:", default=True),
        st.Page(PAGES / "market.py", title="Market", icon=":material/euro:"),
        st.Page(PAGES / "renewables.py", title="Renewables vs weather", icon=":material/air:"),
        st.Page(PAGES / "meter_fleet.py", title="Meter fleet", icon=":material/electric_meter:"),
    ]
)
filters.keep()
if navigation.title != OVERVIEW:  # the Overview is always all of Italy around today
    filters.sidebar(clock.today())
navigation.run()
