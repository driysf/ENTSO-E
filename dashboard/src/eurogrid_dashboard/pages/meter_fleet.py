"""Energy of the simulated meters and inverters, and the state of their clocks."""

from datetime import timedelta

import duckdb
import pandas as pd
import streamlit as st

from eurogrid_dashboard import charts, queries
from eurogrid_dashboard.lakehouse import data_up_to
from eurogrid_dashboard.source import chart, pick_days, read

st.title("Meter fleet")
try:
    bounds = read(*queries.meter_bounds()).iloc[0]
except duckdb.CatalogException:
    bounds = pd.Series({"first_day": None})
if bounds.isna()["first_day"]:
    st.info("No meter data yet: `make stream` starts the meters, and builds silver every 6 hours.")
    st.stop()
clock_day = bounds["clock_day"]
st.caption(
    data_up_to({"energy": bounds["energy"]}, timedelta(minutes=15))
    + (f" Clocks up to the UTC day {clock_day:%d %b %Y}." if not pd.isna(clock_day) else "")
)

zones = read(*queries.zones())["zone"].tolist()
days, types, measure_column = st.columns([1, 1, 1])
with days:
    start, end = pick_days(bounds)
device_types = types.multiselect("Devices", ["meter", "inverter"], default=["meter", "inverter"])
measure = measure_column.radio("Energy", list(queries.MEASURES), horizontal=True)
frame = read(*queries.meter_energy(start, end, tuple(device_types), measure))

st.subheader(f"Energy per quarter-hour: {measure}")
chart(charts.lines(frame, "kwh", "kWh", charts.colors(zones), digits=2), frame)
st.subheader("Clock status (devices per UTC day)")
statuses = read(*queries.clock_status(start, end))
chart(charts.status_bars(statuses), statuses)
st.caption(
    "Simulated devices. Net is import minus export. Clock status: ok, offset (steady but off), "
    "drifting (the offset changes), local_time (sends Rome time as UTC). Times in Rome time; "
    "UTC in the tooltip."
)
