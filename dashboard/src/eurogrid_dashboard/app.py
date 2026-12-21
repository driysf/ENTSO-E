"""The dashboard: `streamlit run src/eurogrid_dashboard/app.py`."""

from pathlib import Path

import streamlit as st

from eurogrid_dashboard import clock, filters

# Not `pages/`: Streamlit would also build its own navigation from a folder with that name.
PAGES = Path(__file__).parent / "views"

st.set_page_config(page_title="eurogrid", page_icon="⚡", layout="wide")
navigation = st.navigation(
    [
        st.Page(PAGES / "overview.py", title="Overview", icon=":material/dashboard:", default=True),
        st.Page(PAGES / "market.py", title="Market", icon=":material/euro:"),
        st.Page(PAGES / "renewables.py", title="Renewables vs weather", icon=":material/air:"),
        st.Page(PAGES / "meter_fleet.py", title="Meter fleet", icon=":material/electric_meter:"),
    ]
)
filters.sidebar(clock.today())
navigation.run()
