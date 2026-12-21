"""Renewables vs weather: how wind and solar output follow the weather (spec, page 2)."""

from datetime import date, timedelta

import pandas as pd
import streamlit as st

from eurogrid_dashboard import charts, clock, components, filters, queries, theme
from eurogrid_dashboard.components import Card, direction, versus
from eurogrid_dashboard.freshness import Source
from eurogrid_dashboard.source import freshness, read
from eurogrid_dashboard.transforms import change, daily, day_range, ratio, split, total

now, today = clock.now(), clock.today()
chosen = filters.current(today)
before = chosen.previous()
CURVE_DAYS = 30
SOURCES = ["generation", "observed weather", "weather forecast"]
ERA5_LABEL = "Last ERA5 observation"
DEFAULT_ZONE = "IT_SOUTH"  # windier than the north, so its power curve says more

components.page(
    "Renewables vs weather",
    f"{chosen.start:%a %d %b} to {chosen.end:%a %d %b %Y} (Rome). "
    f"{theme.zones_text(chosen.zones)}. Observed weather is ERA5 reanalysis at a few points per "
    "zone; the forecast is the one issued the day before.",
)
checked: list[Source] = []
with components.section("data freshness"):
    checked = freshness(now)
    components.data_up_to(checked, SOURCES)
    components.banners(checked, now, SOURCES)

if not chosen.zones:
    components.empty("No zone selected: choose at least one in the sidebar.")
    st.stop()

ZONES = chosen.zones
PERIOD_DAYS = day_range(chosen.start, chosen.end)
VERSUS = f"vs the {before.days} days before"


def energy_card(label: str, column: str, now_: pd.DataFrame, then: pd.DataFrame) -> Card:
    current, previous = total(now_, column), total(then, column)
    difference = change(current, previous)
    gwh = now_.assign(gwh=now_[column] / 1000)
    return Card(
        label,
        theme.energy(current),
        f"{theme.zones_text(ZONES)}, this period",
        versus(theme.signed(difference, theme.energy), VERSUS),
        direction(difference, 0.5),
        daily(gwh, "local_date", "gwh", PERIOD_DAYS),
    )


def weather_card() -> Card:
    observed = next((item for item in checked if item.name == "observed weather"), None)
    if observed is None or observed.reaches is None:
        return Card("Last observed weather", "None yet", "ERA5", empty=True)
    local = observed.reaches.astimezone(clock.ROME)
    return Card(
        "Last observed weather",
        f"{clock.ago(observed.reaches, now)} ago",
        f"Up to {local:%a %d %b %H:%M} Rome",
        "Late: " + observed.describe(now).split(". ")[-1] if observed.late else "On schedule",
        "down" if observed.late else "flat",
        note="ERA5 arrives about 6 days late; the forecast covers the rest.",
    )


def period_cards(days: pd.DataFrame) -> list[Card]:
    now_, then = split(days, "local_date", chosen.start)
    share, share_before = (
        ratio(total(rows, "wind_solar_mwh"), total(rows, "generation_mwh")) for rows in (now_, then)
    )
    share_change = change(share, share_before)
    shares = days.assign(
        share=days["wind_solar_mwh"] / days["generation_mwh"].where(days["generation_mwh"] > 0)
    )
    return [
        energy_card("Wind generation", "wind_mwh", now_, then),
        energy_card("Solar generation", "solar_mwh", now_, then),
        Card(
            "Wind and solar share",
            theme.share(share),
            "Of all generation, energy-weighted",
            versus(theme.points(share_change), VERSUS),
            direction(share_change, 0.0005),
            daily(shares, "local_date", "share", PERIOD_DAYS),
        ),
        weather_card(),
    ]


with components.section("the KPIs"):
    days = read(*queries.renewable_days(before.start, chosen.end, ZONES))
    components.cards(period_cards(days), per_row=4)


def curve_days() -> tuple[date, date]:
    """The days of the power curves: the period, or, where ERA5 has not reached its end yet,
    as many days up to the last observed hour (at least 30), since forecasts are left out."""
    observed = next((item for item in checked if item.name == "observed weather"), None)
    if observed is None or observed.reaches is None:
        return chosen.start, chosen.end
    last = (observed.reaches - timedelta(hours=1)).astimezone(clock.ROME).date()
    if last >= chosen.end:
        return chosen.start, chosen.end
    return last - timedelta(days=max(chosen.days, CURVE_DAYS) - 1), last


st.write("")
zone = st.columns([1, 3])[0].selectbox(
    "Zone of the charts below",
    ZONES,
    index=ZONES.index(DEFAULT_ZONE) if DEFAULT_ZONE in ZONES else 0,
    format_func=theme.zone_name,
    key="renewables_zone",
)
ZONE = theme.zone_name(zone)
left, right = st.columns(2, gap="large")
CURVES = {
    "wind": (
        "Wind output against wind speed",
        "Wind speed at 100 m, m/s",
        "Wind output, MW",
        theme.WIND,
        0.5,
        "m/s",
    ),
    "solar": (
        "Solar output against radiation",
        "Shortwave radiation, W/m²",
        "Solar output, MW",
        theme.SOLAR,
        50,
        "W/m²",
    ),
}
curve_start, curve_end = curve_days()
moved = (curve_start, curve_end) != (chosen.start, chosen.end)
for column, kind in ((left, "wind"), (right, "solar")):
    title, x_title, y_title, color, width, unit = CURVES[kind]
    with column, components.section(f"the {kind} curve"):
        sample_query, bins_query = queries.weather_curve(curve_start, curve_end, zone, kind)
        points, bins = read(*sample_query), read(*bins_query)
        if points.empty:
            components.empty(
                f"No hour of {ZONE} from {curve_start:%d %b} to {curve_end:%d %b} has both "
                f"{kind} output and observed weather."
            )
            continue
        components.chart(
            f"{title}, {ZONE}, {curve_start:%d %b} to {curve_end:%d %b}",
            f"One dot per observed hour; the line is the median output per {width:g} {unit}, the "
            "band its middle half. Where the line flattens, output saturates."
            + (
                " The last days observed: ERA5 does not cover the chosen period yet."
                if moved
                else ""
            ),
            charts.scatter_with_median(
                points,
                bins,
                "weather",
                "mw",
                x_title,
                y_title,
                color,
                x_format=",.1f" if kind == "wind" else ",.0f",
            ),
            bins,
        )

with components.section("output and weather over time"):
    kind = st.radio(
        "Show",
        ["wind", "solar"],
        horizontal=True,
        key="renewables_kind",
        format_func=str.capitalize,
    )
    step = queries.grain(chosen.days, 3)
    hours = read(*queries.output_and_weather(chosen.start, chosen.end, zone, step))
    output, observed, forecast = (
        ("wind_mw", "wind_observed", "wind_forecast")
        if kind == "wind"
        else ("solar_mw", "radiation_observed", "radiation_forecast")
    )
    if hours.empty or hours[[output, observed, forecast]].dropna(how="all").empty:
        components.empty(f"No {kind} output or weather for {ZONE} in this period.")
    else:
        _title, x_title, y_title, color, _width, unit = CURVES[kind]
        # ERA5 ends inside the period: a line where it ends, and the forecast hours shaded.
        # It ends before the period: everything is forecast, which the caption says, unshaded.
        spans, ends = [], None
        first, last = pd.Timestamp(hours["ts_local"].min()), pd.Timestamp(hours["ts_local"].max())
        until = hours["observed_until"].dropna()
        if not until.empty:
            ends = pd.Timestamp(until.iloc[0]).tz_convert(clock.ROME).tz_localize(None)
        partly = ends is not None and first < ends < last
        if partly:
            spans.append(charts.Span(ends, last))
        coverage = (
            "Solid weather is observed (ERA5); dashed is the forecast, shaded after the last ERA5 "
            "observation."
            if partly
            else "All of it is the forecast (dashed): the last ERA5 observation, "
            f"{ends:%d %b %H:%M}, is before the period."
            if ends is not None and ends <= first
            else "Weather is observed (ERA5)."
        )
        weather = "Wind speed" if kind == "wind" else "Radiation"
        figure = charts.aligned(
            hours,
            charts.Aligned(
                [
                    charts.Panel(y_title, [charts.Line(output, "Output", color, "MW", 0)]),
                    charts.Panel(
                        x_title,
                        [
                            charts.Line(observed, f"{weather}, observed", theme.TEXT, unit),
                            charts.Line(
                                forecast,
                                f"{weather}, forecast",
                                theme.TEXT,
                                unit,
                                dash=theme.FORECAST_DASH,
                                opacity=theme.FORECAST_OPACITY,
                            ),
                        ],
                    ),
                ],
                spans,
            ),
        )
        if partly:
            charts.mark(figure, ends, ERA5_LABEL, dash="dash")
        if chosen.end >= today:
            charts.now_line(figure, now)
        components.chart(
            f"{kind.capitalize()} output and weather, {ZONE}",
            f"Output above, weather below, on one time axis. {coverage} Means per {step.label}.",
            figure,
            hours[["ts_local", "ts_utc", output, observed, forecast]],
        )

st.caption(
    "Generation derived from ENTSO-E Transparency Platform data. Weather from Open-Meteo "
    "(ERA5 reanalysis and forecasts, CC BY 4.0)."
)
