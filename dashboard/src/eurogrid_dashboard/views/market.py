"""Market: how prices formed over the period, and why (docs/dashboard-spec.md, page 1)."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from eurogrid_dashboard import charts, clock, components, filters, queries, theme
from eurogrid_dashboard.components import Card, direction, versus
from eurogrid_dashboard.freshness import Source
from eurogrid_dashboard.source import freshness, read
from eurogrid_dashboard.transforms import change, daily, day_range, ratio, split, total

now, today = clock.now(), clock.today()
chosen = filters.current(today)
before = chosen.previous()

components.page(
    "Market",
    f"{chosen.start:%a %d %b} to {chosen.end:%a %d %b %Y} (Rome). "
    f"{theme.zones_text(chosen.zones)}. Prices are the zones' day-ahead prices; "
    "Italy's is weighted by load.",
)
checked: list[Source] = []
with components.section("data freshness"):
    checked = freshness(now)
    components.data_up_to(checked, ["prices", "load", "generation"])
    components.banners(checked, now, ["prices", "load", "generation"])

if not chosen.zones:
    components.empty("No zone selected: choose at least one in the sidebar.")
    st.stop()

ZONES = chosen.zones
PERIOD_DAYS = day_range(chosen.start, chosen.end)
VERSUS = f"vs the {before.days} days before"
ZONE_TEXT = theme.zones_text(ZONES)


def period_cards(days: pd.DataFrame) -> list[Card]:
    """The four KPIs of the period, each against the period before."""
    now_, then = split(days, "local_date", chosen.start)
    shares = days.assign(
        price=days["price_sum"] / days["priced_hours"],
        congested=days["congested_hours"] / days["spread_hours"].where(days["spread_hours"] > 0),
        renewable=days["renewable_mwh"] / days["generation_mwh"].where(days["generation_mwh"] > 0),
    )

    def mean_price(rows: pd.DataFrame) -> float | None:
        return ratio(total(rows, "price_sum"), total(rows, "priced_hours"))

    def congested(rows: pd.DataFrame) -> float | None:
        return ratio(total(rows, "congested_hours"), total(rows, "spread_hours"))

    def renewable(rows: pd.DataFrame) -> float | None:
        return ratio(total(rows, "renewable_mwh"), total(rows, "generation_mwh"))

    def peak(rows: pd.DataFrame) -> float | None:
        values = rows["price_max"].dropna()
        return None if values.empty else float(values.max())

    price, peak_now, spread, share = mean_price(now_), peak(now_), congested(now_), renewable(now_)
    price_change = change(price, mean_price(then))
    peak_change = change(peak_now, peak(then))
    spread_change = change(spread, congested(then))
    share_change = change(share, renewable(then))
    peak_hour = None
    if peak_now is not None:
        row = now_.loc[now_["price_max"].idxmax()]
        peak_hour = pd.Timestamp(row["dearest_hour"]).tz_convert(clock.ROME)
    generation = next((item for item in checked if item.name == "generation"), None)
    reach = (
        f"{generation.reaches.astimezone(clock.ROME):%a %d %b %H:%M} Rome"
        if generation is not None and generation.reaches is not None
        else "unknown"
    )
    return [
        Card(
            "Mean price",
            theme.eur_mwh(price),
            f"{ZONE_TEXT}, load-weighted",
            versus(theme.signed(price_change, theme.eur_mwh), VERSUS),
            direction(price_change, 0.05),
            daily(shares, "local_date", "price", PERIOD_DAYS),
        ),
        Card(
            "Dearest hour",
            theme.eur_mwh(peak_now),
            f"{peak_hour:%a %d %b, %H:%M} Rome" if peak_hour is not None else "No prices",
            versus(theme.signed(peak_change, theme.eur_mwh), VERSUS),
            direction(peak_change, 0.05),
            daily(shares, "local_date", "price_max", PERIOD_DAYS),
            "Highest hourly price of the selected zones together.",
        ),
        Card(
            "Hours with split zones",
            theme.share(spread),
            f"Zonal spread of {queries.CONGESTED_EUR_MWH} EUR/MWh or more",
            versus(theme.points(spread_change), VERSUS),
            direction(spread_change, 0.0005),
            daily(shares, "local_date", "congested", PERIOD_DAYS),
            "A sign of congestion between zones. Needs two zones or more.",
        ),
        Card(
            "Renewable share",
            theme.share(share),
            f"Energy-weighted; generation up to {reach}",
            versus(theme.points(share_change), VERSUS),
            direction(share_change, 0.0005),
            daily(shares, "local_date", "renewable", PERIOD_DAYS),
        ),
    ]


with components.section("the KPIs"):
    days = read(*queries.market_days(before.start, chosen.end, ZONES))
    components.cards(period_cards(days), per_row=4)

st.write("")
with components.section("the price heatmap"):
    zone = st.columns([1, 3])[0].selectbox(
        "Zone of the heatmap",
        [theme.ITALY, *ZONES],
        format_func=lambda name: (
            "Italy (load-weighted)" if name == theme.ITALY else theme.zone_name(name)
        ),
        key="market_heatmap_zone",
    )
    weekly = chosen.days > queries.WEEKLY_HEATMAP_DAYS
    cells = read(*queries.heatmap(chosen.start, chosen.end, zone))
    if cells.empty:
        components.empty("No prices in this period: run the ENTSO-E backfill (see the README).")
    else:
        components.chart(
            f"Price by hour of day and {'week' if weekly else 'date'}, {theme.zone_name(zone)}",
            "Each cell is the mean price of that hour (Rome time); darker is dearer. Read down a "
            "column for the day's shape, across a row for how an hour drifts.",
            charts.heatmap(cells, "EUR/MWh", weekly),
            cells.pivot_table(index="hour", columns="day", values="price").reset_index(),
        )


def with_now(figure: go.Figure) -> go.Figure:
    """A "now" line when the period reaches today or tomorrow."""
    return charts.now_line(figure, now) if chosen.end >= today else figure


step = queries.grain(chosen.days, 2)
steps = pd.DataFrame()
with components.section("the zonal spread"):
    steps = read(*queries.market_steps(chosen.start, chosen.end, ZONES, step))
    if len(ZONES) < 2:
        components.empty("The zonal spread needs two zones or more: add one in the sidebar.")
    elif steps["spread"].dropna().empty:
        components.empty("No hour in this period has prices for two zones or more.")
    else:
        named = steps.assign(
            dearest=steps["dearest_zone"].map(lambda code: f"{theme.zone_name(code)} ({code})"),
            cheapest=steps["cheapest_zone"].map(lambda code: f"{theme.zone_name(code)} ({code})"),
        )
        components.chart(
            "Zonal spread",
            "Dearest minus cheapest selected zone. Zero when the market is coupled, so each spike "
            f"is congestion between zones. Highest per {step.label}.",
            with_now(
                charts.area(
                    named,
                    charts.Line("spread", "Spread", theme.SERIES[6], "EUR/MWh"),
                    ("dearest", "cheapest"),
                    "<br>dearest %{customdata[1]}<br>cheapest %{customdata[2]}",
                )
            ),
            steps[["ts_local", "ts_utc", "spread", "dearest_zone", "cheapest_zone"]],
        )

left, right = st.columns(2, gap="large")
with left, components.section("the generation mix"):
    mix_step = queries.grain(chosen.days, len(theme.FUELS))
    mix = read(*queries.mix(chosen.start, chosen.end, ZONES, mix_step))
    if mix.empty:
        components.empty("No generation in this period: it arrives the day after (see Freshness).")
    else:
        components.chart(
            "Generation mix",
            f"Mean generation per {mix_step.label} by fuel, stacked: the top edge is the total of "
            "the selected zones.",
            charts.stacked_area(mix, "mw", "MW"),
            mix.pivot_table(index="ts_local", columns="fuel", values="mw").reset_index(),
        )

with right, components.section("price against renewable share"):
    sample_query, bins_query = queries.price_vs_renewables(chosen.start, chosen.end, ZONES)
    points, bins = read(*sample_query), read(*bins_query)
    if points.empty:
        components.empty("No hour in this period has both prices and generation.")
    else:
        components.chart(
            "Price against renewable share",
            "One dot per hour; the line is the median price of each 5 pp band of the share, the "
            "band its middle half. A falling line is the merit-order effect.",
            charts.scatter_with_median(
                points,
                bins,
                "renewable_share",
                "price",
                "Renewable share of generation",
                "Price, EUR/MWh",
                theme.SERIES[0],
                x_format=".0%",
                y_digits=1,
            ),
            bins,
        )

with components.section("residual load and price"):
    if steps.empty or steps["residual_mw"].dropna().empty:
        components.empty(
            "No residual load in this period: load and generation arrive the day after."
        )
    else:
        shown = steps.assign(residual_gw=steps["residual_mw"] / 1000)
        components.chart(
            "Residual load and price",
            "Residual load (load minus wind and solar) above, price below, on one time axis: the "
            f"price follows what wind and solar leave to the other plants. Means per {step.label}.",
            with_now(
                charts.aligned(
                    shown,
                    charts.Aligned(
                        [
                            charts.Panel(
                                "Residual load, GW",
                                [
                                    charts.Line(
                                        "residual_gw", "Residual load", theme.SERIES[2], "GW"
                                    )
                                ],
                            ),
                            charts.Panel(
                                "Price, EUR/MWh",
                                [charts.Line("price", "Price", theme.ITALY_COLOR, "EUR/MWh")],
                            ),
                        ]
                    ),
                ),
            ),
            shown[["ts_local", "ts_utc", "residual_mw", "price"]],
        )

st.caption(
    "Derived from ENTSO-E Transparency Platform data. Prices are day-ahead zonal prices; the "
    "load-weighted proxy is not the PUN Index GME (ADR 0011)."
)
