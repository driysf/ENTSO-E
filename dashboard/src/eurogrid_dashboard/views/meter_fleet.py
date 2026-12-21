"""Meter fleet: is the simulated fleet healthy, and when do homes import and export (page 3)."""

from datetime import timedelta

import pandas as pd
import streamlit as st

from eurogrid_dashboard import charts, clock, components, dagster, filters, queries, theme
from eurogrid_dashboard.components import Card, direction, versus
from eurogrid_dashboard.freshness import Source
from eurogrid_dashboard.source import freshness, health, read_or_none
from eurogrid_dashboard.transforms import (
    as_date,
    change,
    coverage,
    daily,
    day_range,
    ratio,
    so_far,
    split,
    total,
)

now, today = clock.now(), clock.today()
yesterday = today - timedelta(days=1)
chosen = filters.current(today)
before = chosen.previous()
# The minimum data before a chart can say something, rather than draw a misleading line.
PROFILE_HOURS = 24  # every hour of the day at least once
FLOW_HOURS = 1

components.page(
    "Meter fleet",
    f"{chosen.start:%a %d %b} to {chosen.end:%a %d %b %Y} (Rome). "
    f"{theme.zones_text(chosen.zones)}. Simulated household meters and PV inverters, streamed "
    "through Kafka and built into silver every 6 hours.",
)


def stream_stopped() -> bool:
    """Whether `make stream-down` stopped the stream on purpose, as Dagster's schedules say."""
    if dagster.url() is None:
        return False
    try:
        return health(now.replace(second=0, microsecond=0)).stream_stopped
    except Exception:  # Dagster down: assume the stream should run
        return False


STOPPED = stream_stopped()
START = (
    "The stream is stopped (make stream-down); `make stream` starts it."
    if STOPPED
    else "Start the stream with `make stream`."
)
checked: list[Source] = []
with components.section("data freshness"):
    checked = freshness(now)
    components.data_up_to(checked, ["meter data"])
    if STOPPED:
        st.info(
            "The stream is stopped on purpose (make stream-down), so no new meter data is "
            "expected and its checks are paused. `make stream` starts it again.",
            icon=":material/pause_circle:",
        )
    else:
        components.banners(checked, now, ["meter data"])

if not chosen.zones:
    components.empty("No zone selected: choose at least one in the sidebar.")
    st.stop()

ZONES = chosen.zones
PERIOD_DAYS = day_range(chosen.start, min(chosen.end, today))
VERSUS = f"vs the {before.days} days before"

days = read_or_none(queries.meter_days(before.start, chosen.end, ZONES))
clocks = read_or_none(queries.clock_days(before.start, chosen.end, ZONES))
quarters_with_data = read_or_none(queries.meter_coverage(chosen.start, chosen.end, ZONES))
if days is None or clocks is None or quarters_with_data is None:
    components.empty(f"No meter tables yet. {START}")
    st.stop()
current_days, previous_days = split(days, "day", chosen.start)
if current_days.empty:
    components.empty(f"No meter data in this period. {START}")
    st.stop()
covered = coverage(quarters_with_data["ts_utc"])


def fleet_cards(energy: pd.DataFrame, verdicts: pd.DataFrame) -> list[Card]:
    """Devices reporting, net import today, export share and clock corrections."""
    devices = verdicts.groupby("day", as_index=False)["devices"].sum()
    latest = devices.iloc[-1] if not devices.empty else None
    earlier = devices.iloc[-2] if len(devices) > 1 else None
    device_change = (
        None
        if latest is None or earlier is None
        else change(float(latest["devices"]), float(earlier["devices"]))
    )
    quarters = read_or_none(queries.meter_quarters((yesterday, today), ZONES))
    progress = so_far(quarters, today, "net_wh") if quarters is not None else None
    net_change = (
        None
        if progress is None or progress.today is None
        else change(progress.today, progress.yesterday)
    )

    def export_share(rows: pd.DataFrame) -> float | None:
        return ratio(total(rows, "export_wh"), total(rows, "import_wh"))

    def corrected(rows: pd.DataFrame) -> float | None:
        return ratio(total(rows, "corrected_readings"), total(rows, "readings"))

    export_now, corrected_now = export_share(current_days), corrected(current_days)
    export_change = change(export_now, export_share(previous_days))
    corrected_change = change(corrected_now, corrected(previous_days))
    shares = energy.assign(
        net_mwh=energy["net_wh"] / 1e6,
        export=energy["export_wh"] / energy["import_wh"].where(energy["import_wh"] > 0),
        corrected=energy["corrected_readings"] / energy["readings"].where(energy["readings"] > 0),
    )
    devices_card = (
        Card(
            "Devices reporting",
            theme.count(latest["devices"]),
            f"{as_date(latest['day']):%a %d %b} (UTC day)",
            versus(f"{device_change:+,.0f}" if device_change else "", "vs the day before"),
            direction(device_change),
            daily(devices, "day", "devices", PERIOD_DAYS),
            "Meters and inverters with a clock verdict that day.",
        )
        if latest is not None
        else Card("Devices reporting", "No clock verdicts yet", "", empty=True)
    )
    net_card = (
        Card(
            "Net import today",
            theme.energy(progress.today / 1e6),
            f"Until {progress.until:%H:%M} Rome",
            versus(
                theme.signed(None if net_change is None else net_change / 1e6, theme.energy),
                "vs yesterday, same hours",
            ),
            direction(net_change),
            daily(shares, "day", "net_mwh", PERIOD_DAYS),
        )
        if progress is not None and progress.today is not None and progress.until is not None
        else Card(
            "Net import today",
            "No meter data today",
            "",
            note=START.replace("`", ""),
            empty=True,
        )
    )
    return [
        devices_card,
        net_card,
        Card(
            "Export share",
            theme.share(export_now),
            "Export over import, this period",
            versus(theme.points(export_change), VERSUS),
            direction(export_change, 0.0005),
            daily(shares, "day", "export", PERIOD_DAYS),
        ),
        Card(
            "Clock-corrected readings",
            theme.share(corrected_now),
            "Share of readings, this period",
            versus(theme.points(corrected_change), VERSUS),
            direction(corrected_change, 0.0005),
            daily(shares, "day", "corrected", PERIOD_DAYS),
            "Readings whose timestamps were moved to the device's true clock.",
        ),
    ]


with components.section("the KPIs"):
    components.cards(fleet_cards(days, clocks), per_row=4)

st.write("")
left, right = st.columns(2, gap="large")
with left, components.section("the daily profile"):
    st.markdown("#### Average daily profile of net import")
    profile = read_or_none(queries.meter_profile(chosen.start, chosen.end, ZONES))
    if covered.hours < PROFILE_HOURS or profile is None or profile.empty:
        components.empty(covered.needs(covered.hours, PROFILE_HOURS))
    else:
        components.chart(
            "",
            "Mean net import of the fleet per hour of the day (Rome), in kW; the band is the 10th "
            "to 90th percentile over the days. Below zero, the homes export more than they draw.",
            charts.profile(profile, "kW"),
            profile,
        )

with right, components.section("clock status"):
    st.markdown("#### Clock status per day")
    full_days = clocks[clocks["day"].map(as_date).isin(covered.full_utc_days)]
    if full_days.empty:
        components.empty(
            covered.needs(covered.best_utc_day_hours, 24) + " Clock verdicts need a full UTC day."
        )
    else:
        components.chart(
            "",
            "Devices per clock verdict and full UTC day, stacked: the top is the devices "
            "reporting. Only OK needs no correction.",
            charts.status_bars(full_days),
            full_days.pivot_table(
                index="day", columns="clock_status", values="devices"
            ).reset_index(),
        )

with components.section("import and export"):
    st.markdown("#### Import and export")
    step = queries.grain(chosen.days, 2, finest=queries.QUARTER)
    flows = read_or_none(queries.meter_flows(chosen.start, chosen.end, ZONES, step))
    if covered.hours < FLOW_HOURS or flows is None or flows.empty:
        components.empty(covered.needs(covered.hours, FLOW_HOURS, unit="min"))
    else:
        components.chart(
            "",
            "The fleet's import above zero and its export below, as mean power per "
            f"{step.label} in kW. Export is the homes' solar surplus, so it peaks at midday.",
            charts.mirrored(
                flows,
                charts.Line("import_kw", "Import", theme.SERIES[0], "kW", 0),
                charts.Line("export_kw", "Export", theme.SOLAR, "kW", 0),
                "kW (export below zero)",
            ),
            flows,
        )

full_rome_days = current_days[current_days["day"].map(as_date).isin(covered.full_rome_days)]
not_a_day = covered.needs(covered.best_utc_day_hours, 24) + " Daily figures need a full day."
left, right = st.columns(2, gap="large")
with left, components.section("data quality"):
    st.markdown("#### Data-quality shares per day")
    if full_rome_days.empty:
        components.empty(not_a_day)
    else:
        rejected = read_or_none(queries.rejected_days(chosen.start, chosen.end))
        quality = full_rome_days.assign(
            quarantined=100 * full_rome_days["quarantined_readings"] / full_rome_days["readings"],
            corrected=100 * full_rome_days["corrected_readings"] / full_rome_days["readings"],
        )
        lines = [
            charts.Line("quarantined", "From quarantine", theme.SERIES[1], "%", 2),
            charts.Line("corrected", "Clock-corrected", theme.SERIES[6], "%", 2),
        ]
        if rejected is not None and not rejected.empty:
            by_day = rejected.assign(day=rejected["day"].map(as_date)).set_index("day")["rejected"]
            events = quality["day"].map(as_date).map(by_day).fillna(0)
            quality = quality.assign(rejected=100 * events / (quality["readings"] + events))
            lines.append(charts.Line("rejected", "Rejected", theme.SERIES[2], "%", 2))
        components.chart(
            "",
            "Per full day: events rejected by the contract, readings that waited in quarantine, "
            "and readings with a corrected clock. Rejected events count by UTC day, for all zones.",
            charts.lines(quality, lines, "% of events", daily=True, x="day"),
            quality[["day", *(line.column for line in lines)]],
        )

with right, components.section("counter resets"):
    st.markdown("#### Counter resets per day")
    if full_rome_days.empty:
        components.empty(not_a_day)
    else:
        components.chart(
            "",
            "Meters whose cumulative counter went back to zero, as after a replacement; silver "
            "restarts their energy from the new reading. Full days only.",
            charts.day_bars(
                full_rome_days, "day", "counter_resets", "Counter resets", "Resets", theme.MUTED
            ),
            full_rome_days[["day", "counter_resets"]],
        )

st.caption("The meters and inverters are simulated (ADR 0008); no real household data is used.")
