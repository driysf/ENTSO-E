"""Overview: Italy today and tomorrow at a glance (docs/dashboard-spec.md, page 0)."""

from datetime import timedelta

import pandas as pd
import streamlit as st

from eurogrid_dashboard import charts, clock, components, dagster, queries, theme
from eurogrid_dashboard.components import Card, direction, versus
from eurogrid_dashboard.freshness import Source
from eurogrid_dashboard.source import freshness, health, read, read_or_none
from eurogrid_dashboard.transforms import (
    as_date,
    change,
    daily,
    daily_prices,
    day_range,
    latest_complete,
    previous_row,
    so_far,
)

now, today = clock.now(), clock.today()
tomorrow, yesterday = today + timedelta(days=1), today - timedelta(days=1)
SPARK_DAYS = queries.OVERVIEW_SPARK_DAYS
QUERIES = queries.overview(today)

components.page("Italy today and tomorrow", f"{today:%A %d %B %Y}, Rome. All of Italy.")

state: dagster.Health | None = None
health_error = ""
if dagster.url() is not None:
    try:
        state = health(now.replace(second=0, microsecond=0))
    except Exception as error:  # Dagster down must not take the page down
        health_error = str(error)
stream_stopped = state is not None and state.stream_stopped

checked: list[Source] = []
with components.section("data freshness"):
    checked = freshness(now)
    components.banners(checked, now, ["prices", "load", "generation"])


def price_card(prices: pd.DataFrame) -> Card:
    by_day = daily_prices(prices)
    history = [
        by_day[day].price if day in by_day else None
        for day in day_range(today - timedelta(days=SPARK_DAYS - 1), tomorrow)
    ]
    if tomorrow in by_day and today in by_day:
        ahead, now_ = by_day[tomorrow], by_day[today]
        difference = ahead.price - now_.price
        return Card(
            "Tomorrow's price, Italy",
            theme.eur_mwh(ahead.price),
            f"{tomorrow:%a %d %b}, daily mean of the price proxy",
            versus(theme.signed(difference, theme.eur_mwh), "vs today"),
            direction(difference, 0.05),
            history,
            "Weighted with last week's load." if ahead.estimated else "",
        )
    current = by_day.get(today)
    if current is None:
        return Card(
            "Today's price, Italy",
            "No prices yet",
            "",
            note="Run the ENTSO-E backfill (see the README).",
            empty=True,
        )
    return Card(
        "Today's price, Italy",
        theme.eur_mwh(current.price),
        f"{today:%a %d %b}, daily mean of the price proxy",
        history=history,
        note="Tomorrow's prices are published about 14:00 UTC and fetched at 15:30 UTC.",
    )


def system_cards(days: pd.DataFrame) -> list[Card]:
    latest = latest_complete(days)
    if latest is None:
        missing = "No complete day yet"
        note = "Load and generation arrive the day after."
        return [
            Card("Renewable share", missing, "", note=note, empty=True),
            Card("Residual load peak", missing, "", note=note, empty=True),
        ]
    day = as_date(latest["local_date"])
    before = previous_row(days, day)
    period = f"{day:%a %d %b} (latest complete day)"
    spark = day_range(day - timedelta(days=SPARK_DAYS - 1), day)
    share_change = change(
        latest["renewable_share"], None if before is None else before["renewable_share"]
    )
    peak_change = change(
        latest["residual_peak_mw"], None if before is None else before["residual_peak_mw"]
    )
    return [
        Card(
            "Renewable share",
            theme.share(latest["renewable_share"]),
            period,
            versus(theme.points(share_change), "vs the day before"),
            direction(share_change, 0.0005),
            daily(days, "local_date", "renewable_share", spark),
        ),
        Card(
            "Residual load peak",
            theme.power(latest["residual_peak_mw"]),
            period,
            versus(theme.signed(peak_change, theme.power), "vs the day before"),
            direction(peak_change, 1),
            daily(days, "local_date", "residual_peak_mw", spark),
            "Load minus wind and solar, highest hour.",
        ),
    ]


def fleet_card() -> Card:
    days = read_or_none(QUERIES["meter_days"])
    quarters = read_or_none(QUERIES["meter_quarters"])
    action = (
        "The stream is stopped (make stream-down); make stream starts it."
        if stream_stopped
        else "Start the stream with make stream."
    )
    if days is None or quarters is None:
        return Card("Fleet energy today", "No meter tables yet", "", note=action, empty=True)
    progress = so_far(quarters, today, "net_wh")
    if progress.today is None or progress.until is None:
        return Card("Fleet energy today", "No meter data today", "", note=action, empty=True)
    history = daily(
        days.assign(net_mwh=days["net_wh"] / 1e6),
        "day",
        "net_mwh",
        day_range(today - timedelta(days=SPARK_DAYS - 1), today),
    )
    difference = change(progress.today, progress.yesterday)
    return Card(
        "Fleet energy today",
        theme.energy(progress.today / 1e6),
        f"Net import of the simulated meters until {progress.until:%H:%M} Rome",
        versus(
            theme.signed(None if difference is None else difference / 1e6, theme.energy),
            "vs yesterday, same hours",
        ),
        direction(difference, 0),
        history,
    )


def freshness_card() -> Card:
    if not checked:
        return Card("Data freshness", "Could not check", "", empty=True)
    paused = {"meter data"} if stream_stopped else set()
    behind = [source.name for source in checked if source.late and source.name not in paused]
    expected = len(checked) - len(paused)
    notes = ["Observed weather is ERA5, about 6 days late by design."]
    if paused:
        notes.insert(0, "Meter data paused: the stream is stopped.")
    return Card(
        "Data freshness",
        f"{expected - len(behind)} of {expected} on time",
        "Sources against their schedules",
        ("Late: " + ", ".join(behind)) if behind else "All on time",
        "down" if behind else "flat",
        note=" ".join(notes),
    )


def _names(checks: list[dagster.FailingCheck]) -> str:
    return ", ".join(f"{check.check} ({check.asset})" for check in checks)


def health_card() -> Card:
    if dagster.url() is None:
        return Card(
            "Pipeline health",
            "Not connected",
            "",
            note="DAGSTER_GRAPHQL_URL is not set.",
            empty=True,
        )
    if state is None:
        return Card("Pipeline health", "Dagster not reachable", "", note=health_error, empty=True)
    errors = [check for check in state.failing if check.severity == "ERROR"]
    warnings = [check for check in state.failing if check.severity != "ERROR"]
    value = f"{len(errors)} failing" if errors else "Healthy"
    notes = []
    if errors:
        notes.append(f"Failing: {_names(errors)}.")
    if warnings:
        notes.append(f"Warning: {_names(warnings)}.")
    if state.paused:
        notes.append(f"{len(state.paused)} checks paused: their schedules are stopped.")
    difference = state.failed_last_24h - state.failed_24h_before
    return Card(
        "Pipeline health",
        value,
        f"Asset checks; {state.runs_last_24h} runs in the last 24 h",
        f"{state.failed_last_24h} failed runs in 24 h ({difference:+d} vs the 24 h before)",
        direction(difference),
        list(state.failed_per_day.values()),
        " ".join(notes),
    )


cards: list[Card] = []
prices = pd.DataFrame()
days = pd.DataFrame()
with components.section("the KPIs"):
    prices = read(*QUERIES["prices"])
    days = read(*QUERIES["days"])
    cards = [price_card(prices), *system_cards(days), fleet_card(), freshness_card(), health_card()]
if cards:
    components.cards(cards)

st.write("")
with components.section("prices"):
    recent = prices[prices["local_date"].map(as_date) >= yesterday] if not prices.empty else prices
    if recent.empty:
        components.empty(
            "No prices for yesterday to tomorrow: run the ENTSO-E backfill (see the README)."
        )
    else:
        shown = recent.assign(
            cheapest=recent["cheapest_zone"].map(lambda zone: f"{theme.zone_name(zone)} ({zone})"),
            dearest=recent["dearest_zone"].map(lambda zone: f"{theme.zone_name(zone)} ({zone})"),
            weights=recent["estimated_weights"].map(
                {True: "last week's load", False: "actual load"}
            ),
        )
        components.chart(
            "Italy's price, yesterday to tomorrow",
            "The line is Italy's load-weighted price proxy per hour; the band runs from the "
            "cheapest to the dearest zone, so a wide band means the zones split.",
            charts.now_line(
                charts.band_line(
                    shown,
                    charts.Line("price", "Italy (proxy)", theme.ITALY_COLOR, "EUR/MWh"),
                    "low",
                    "high",
                    "Cheapest to dearest zone",
                    ("cheapest", "low", "dearest", "high", "weights"),
                    "<br>cheapest %{customdata[1]} %{customdata[2]:,.1f}<br>dearest "
                    "%{customdata[3]} %{customdata[4]:,.1f}<br>weights: %{customdata[5]}",
                ),
                now,
            ),
            shown[
                [
                    "ts_local",
                    "ts_utc",
                    "price",
                    "low",
                    "cheapest_zone",
                    "high",
                    "dearest_zone",
                    "weights",
                ]
            ],
        )

left, right = st.columns(2, gap="large")
with left, components.section("zone prices"):
    pair = (
        (today, tomorrow)
        if tomorrow in set(prices["local_date"].map(as_date))
        else (yesterday, today)
    )
    zones = read(*queries.zone_day_prices(pair))
    if zones.empty:
        components.empty("No zone prices for these days yet.")
    else:
        wide = (
            zones.assign(day=zones["local_date"].map(as_date))
            .pivot_table(index="zone", columns="day", values="price")
            .reset_index()
        )
        wide.columns = ["zone", *(str(column) for column in wide.columns[1:])]
        first, second = (str(day) for day in pair)
        names = (f"{pair[0]:%a %d %b}", f"{pair[1]:%a %d %b}")
        for column in (first, second):
            if column not in wide:
                wide[column] = float("nan")
        components.chart(
            f"Zone prices, {names[1]} vs {names[0]}",
            "Filled dot: the later day; open dot: the earlier one. The longer the line, the "
            "bigger the change. Daily mean of the zone's hourly prices.",
            charts.dumbbell(wide, first, second, names, "EUR/MWh"),
            wide.rename(columns={first: names[0], second: names[1]}),
        )

with right, components.section("the generation mix"):
    latest = latest_complete(days) if not days.empty else None
    if latest is None:
        components.empty(
            "No complete day of generation yet: run the ENTSO-E backfill (see the README)."
        )
    else:
        day = as_date(latest["local_date"])
        mix = read(*queries.mix(day, day, theme.ZONES, queries.HOUR))
        components.chart(
            f"Generation mix, {day:%a %d %b}",
            "Hourly generation of Italy by fuel, stacked: the top edge is the total. Storage "
            "output is energy given back by pumped hydro and batteries.",
            charts.stacked_area(mix, "mw", "MW"),
            mix.pivot_table(index="ts_local", columns="fuel", values="mw").reset_index(),
        )

st.caption(
    "Derived from ENTSO-E Transparency Platform data. The price proxy is not the PUN Index GME "
    "(ADR 0011). Meters are simulated."
)
