"""The dashboard: `streamlit run src/eurogrid_dashboard/app.py`."""

from pathlib import Path

import streamlit as st

from eurogrid_dashboard import clock, filters

PAGES = Path(__file__).parent / "pages"

st.set_page_config(page_title="eurogrid", page_icon="⚡", layout="wide")
navigation = st.navigation(
    [
        st.Page(PAGES / "overview.py", title="Overview", icon="🏠", default=True),
    ]
)
filters.sidebar(clock.today())
navigation.run()
