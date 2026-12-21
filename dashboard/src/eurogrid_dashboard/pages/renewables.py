"""Wind and solar generation against wind speed and radiation, for one zone."""

from datetime import timedelta

import streamlit as st

from eurogrid_dashboard import charts, queries
from eurogrid_dashboard.lakehouse import data_up_to
from eurogrid_dashboard.source import chart, pick_days, read

st.title("Renewables vs weather")
bounds = read(*queries.renewables_bounds()).iloc[0]
if bounds.isna()["first_day"]:
    st.info("No gold data yet: backfill ENTSO-E and the weather first (see the README).")
    st.stop()
latest = {"generation": bounds["generation"], "weather": bounds["weather"]}
st.caption(data_up_to(latest, timedelta(hours=1)))

zones = read(*queries.zones())["zone"].tolist()
days, picked = st.columns([1, 2])
with days:
    start, end = pick_days(bounds)
zone = picked.selectbox("Zone", zones)
frame = read(*queries.renewables(start, end, zone))

wind, solar = st.columns(2)
with wind:
    st.subheader("Wind")
    columns = ["ts_local", "ts_utc", "wind_speed_100m_ms", "wind_mw"]
    figure = charts.scatter(frame, "wind_speed_100m_ms", "wind_mw", "m/s at 100 m", "MW")
    chart(figure, frame[columns])
with solar:
    st.subheader("Solar")
    columns = ["ts_local", "ts_utc", "shortwave_radiation_wm2", "solar_mw"]
    figure = charts.scatter(frame, "shortwave_radiation_wm2", "solar_mw", "W/m² radiation", "MW")
    chart(figure, frame[columns])
st.caption(
    "Derived from ENTSO-E Transparency Platform data; weather by Open-Meteo.com. One dot per hour, "
    "Rome time and UTC in the tooltip."
)
