"""Hourly price, renewable share and residual load per zone."""

from datetime import timedelta

import streamlit as st

from eurogrid_dashboard import charts, queries
from eurogrid_dashboard.lakehouse import data_up_to
from eurogrid_dashboard.source import chart, pick_days, read

st.title("Market")
bounds = read(*queries.market_bounds()).iloc[0]
if bounds.isna()["first_day"]:
    st.info("No gold data yet: backfill ENTSO-E first (see the README).")
    st.stop()
st.caption(data_up_to({"prices": bounds["prices"], "load": bounds["load"]}, timedelta(hours=1)))

zones = read(*queries.zones())["zone"].tolist()
palette = charts.colors(zones)
days, picked = st.columns([1, 2])
with days:
    start, end = pick_days(bounds)
selected = picked.multiselect("Zones", zones, default=zones)
frame = read(*queries.market(start, end, tuple(selected)))
shown = {zone: palette[zone] for zone in selected}

st.subheader("Day-ahead price")
chart(charts.lines(frame, "price_eur_mwh", "EUR/MWh", shown), frame)
st.subheader("Renewable share of generation")
shares = frame.assign(renewable_share=frame["renewable_share"] * 100)
chart(charts.lines(shares, "renewable_share", "%", shown), shares)
st.subheader("Residual load (load minus wind and solar)")
chart(charts.lines(frame, "residual_load_mw", "MW", shown, digits=0), frame)
st.caption(
    "Derived from ENTSO-E Transparency Platform data. Times in Rome time; UTC in the tooltip."
)
