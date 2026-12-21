"""The dashboard: `streamlit run app.py`."""

from pathlib import Path

import streamlit as st

PAGES = Path(__file__).parent / "pages"

st.set_page_config(page_title="eurogrid", layout="wide")
st.navigation(
    [
        st.Page(PAGES / "market.py", title="Market", default=True),
        st.Page(PAGES / "renewables.py", title="Renewables vs weather"),
        st.Page(PAGES / "meter_fleet.py", title="Meter fleet"),
    ]
).run()
