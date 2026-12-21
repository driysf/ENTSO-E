"""The dashboard's SQL: gold and the silver aggregates, never event-level tables.

DuckDB does the aggregating and the resampling, so that a chart gets at most about 5,000 points.
Each function returns its SQL and parameters, so that one cached function runs them all and tests
can run them on a DuckDB file. Table and column names in the SQL are constants; values are always
parameters. Days are Rome days, both ends included.
"""

from datetime import date, timedelta
from typing import Any, NamedTuple

from eurogrid_dashboard import theme

Query = tuple[str, tuple[Any, ...]]

ZONE_HOURLY = "lakehouse.gold.zone_hourly"
NATIONAL = "lakehouse.gold.national_hourly"
MIX = "lakehouse.gold.generation_mix_hourly"
OBSERVED = "lakehouse.silver.weather_observed_hourly"
FORECAST = "lakehouse.silver.weather_forecast_hourly"
METER_ENERGY = "lakehouse.silver.meter_energy_15min"
METER_CLOCKS = "lakehouse.silver.meter_clock_daily"
METER_REJECTED = "lakehouse.silver.meter_rejected_daily"
ROME_DAY = "timezone('Europe/Rome', ts_utc)::date"

MAX_POINTS = 5000
SAMPLE = 5000  # hours in a scatter; the medians use all of them
CONGESTED_EUR_MWH = 5  # a zonal spread from this counts as a congested hour
WEEKLY_HEATMAP_DAYS = 200


class Grain(NamedTuple):
    """A resampling step: its name, its DuckDB interval and its length in hours."""

    label: str
    interval: str
    hours: float


QUARTER = Grain("15 minutes", "15 minutes", 0.25)
HOUR = Grain("hour", "1 hour", 1)
GRAINS = (
    QUARTER,
    HOUR,
    Grain("3 hours", "3 hours", 3),
    Grain("6 hours", "6 hours", 6),
    Grain("day", "1 day", 24),
    Grain("week", "7 days", 168),
)


def grain(days: int, series: int, finest: Grain = HOUR, limit: int = MAX_POINTS) -> Grain:
    """The finest step from `finest` on that keeps `series` lines over `days` within `limit`."""
    for step in GRAINS:
        if step.hours >= finest.hours and series * days * 24 / step.hours <= limit:
            return step
    return GRAINS[-1]


def _fuel_case(column: str = "fuel_group") -> str:
    """Fold the fuel groups into the charts' fuels."""
    whens = " ".join(
        f"when {column} in ({', '.join(repr(group) for group in fuel.groups)}) then {fuel.label!r}"
        for fuel in theme.FUELS
    )
    return f"case {whens} else 'Coal, oil and other' end"


def _zone_hours() -> str:
    """The selected zones added up per hour: a load-weighted price, the spread, sums."""
    return f"""
        select
            ts_utc,
            any_value(ts_local) as ts_local,
            any_value(local_date) as local_date,
            coalesce(
                sum(price_eur_mwh * load_mw)
                    / nullif(sum(load_mw) filter (where price_eur_mwh is not null), 0),
                avg(price_eur_mwh)
            ) as price,
            max(price_eur_mwh) - min(price_eur_mwh) as spread,
            count(price_eur_mwh) as priced_zones,
            arg_max(zone, price_eur_mwh) as dearest_zone,
            arg_min(zone, price_eur_mwh) as cheapest_zone,
            case when count(residual_load_mw) = count(*) then sum(residual_load_mw) end
                as residual_mw,
            sum(renewable_mw) filter (where generation_mw is not null) as renewable_mw,
            sum(generation_mw) filter (where renewable_mw is not null) as generation_mw,
            sum(wind_mw) as wind_mw,
            sum(solar_mw) as solar_mw,
            sum(generation_mw) filter (where wind_mw is not null and solar_mw is not null)
                as wind_solar_basis_mw
        from {ZONE_HOURLY}
        where local_date between ? and ? and list_contains(?, zone)
        group by ts_utc
    """


# --- freshness -------------------------------------------------------------------------------


OVERVIEW_SPARK_DAYS = 14


def overview(today: date) -> dict[str, Query]:
    """The Overview's queries, also run by `serve.py` to warm the cache before the first visit."""
    spark_start = today - timedelta(days=OVERVIEW_SPARK_DAYS - 1)
    return {
        "prices": italy_prices(spark_start, today + timedelta(days=1)),
        "days": italy_days(today - timedelta(days=OVERVIEW_SPARK_DAYS + 1), today),
        "meter_days": meter_days(spark_start, today, theme.ZONES),
        "meter_quarters": meter_quarters((today - timedelta(days=1), today), theme.ZONES),
    }


def latest() -> Query:
    """The start of the last period of each batch source."""
    return (
        f"""
        select
            (select max(ts_utc) from {ZONE_HOURLY} where price_eur_mwh is not null) as prices,
            (select max(ts_utc) from {ZONE_HOURLY} where load_mw is not null) as load,
            (select max(ts_utc) from {ZONE_HOURLY} where generation_mw is not null) as generation,
            (select max(ts_utc) from {OBSERVED}) as weather,
            (select max(ts_utc) from {FORECAST} where lead_days = 1) as forecast
        """,
        (),
    )


def latest_meters() -> Query:
    """The last quarter-hour of meter energy. Fails if the stream never ran."""
    return f"select max(ts_utc) as meters from {METER_ENERGY}", ()


# --- Italy -----------------------------------------------------------------------------------


def italy_prices(start: date, end: date) -> Query:
    """Italy's hourly price proxy, and the cheapest and dearest zone.

    Zonal prices weighted by each zone's load; where there is no actual load yet (today,
    tomorrow), by its load at the same hour a week earlier (`estimated_weights`).
    """
    return (
        f"""
        with zones as (
            select zone, ts_utc, ts_local, local_date, price_eur_mwh as price, load_mw
            from {ZONE_HOURLY}
            where local_date between ?::date - 8 and ?
        ),
        weighted as (
            select
                hour.local_date, hour.ts_utc, hour.ts_local, hour.zone, hour.price,
                coalesce(hour.load_mw, week_before.load_mw) as weight,
                hour.load_mw is null as estimated
            from zones as hour
            left join zones as week_before
                on week_before.zone = hour.zone
                and week_before.ts_utc = hour.ts_utc - interval 7 day
            where hour.local_date between ? and ? and hour.price is not null
        )
        select
            local_date, ts_utc, ts_local,
            coalesce(sum(price * weight) / nullif(sum(weight), 0), avg(price)) as price,
            bool_or(estimated) as estimated_weights,
            min(price) as low, max(price) as high,
            arg_min(zone, price) as cheapest_zone, arg_max(zone, price) as dearest_zone,
            count(*) as zones
        from weighted
        group by local_date, ts_utc, ts_local
        order by ts_utc
        """,
        (start, end, start, end),
    )


def italy_days(start: date, end: date) -> Query:
    """Per day: Italy's renewable share and residual-load peak, and whether the day is complete."""
    return (
        f"""
        select
            local_date,
            sum(renewable_mw) filter (where generation_mw is not null)
                / nullif(sum(generation_mw) filter (where renewable_mw is not null), 0)
                as renewable_share,
            max(residual_load_mw) as residual_peak_mw,
            count(*) filter (where renewable_mw is not null and generation_mw is not null)
                as hours_with_generation,
            date_diff(
                'hour',
                timezone('Europe/Rome', local_date::timestamp),
                timezone('Europe/Rome', (local_date + 1)::timestamp)
            ) as hours_in_day
        from {NATIONAL}
        where local_date between ? and ?
        group by local_date
        order by local_date
        """,
        (start, end),
    )


def zone_day_prices(days: tuple[date, ...]) -> Query:
    """Each zone's mean price on these days."""
    return (
        f"""
        select zone, local_date, avg(price_eur_mwh) as price, count(price_eur_mwh) as hours
        from {ZONE_HOURLY}
        where list_contains(?, local_date) and price_eur_mwh is not null
        group by zone, local_date
        order by zone, local_date
        """,
        (list(days),),
    )


def mix(start: date, end: date, zones: tuple[str, ...], step: Grain) -> Query:
    """Mean generation per fuel and step, in MW, of the selected zones."""
    return (
        f"""
        with hours as (
            select ts_utc, any_value(ts_local) as ts_local, {_fuel_case()} as fuel,
                sum(generation_mw) as mw
            from {MIX}
            where ts_local::date between ? and ? and list_contains(?, zone)
                and generation_mw is not null
            group by ts_utc, fuel
        ),
        steps as (
            select time_bucket(interval '{step.interval}', ts_local) as bucket,
                count(distinct ts_utc) as hours
            from hours
            group by bucket
        )
        select
            time_bucket(interval '{step.interval}', hours.ts_local) as ts_local,
            min(hours.ts_utc) as ts_utc,
            hours.fuel,
            sum(hours.mw) / any_value(steps.hours) as mw
        from hours
        inner join steps on steps.bucket = time_bucket(interval '{step.interval}', hours.ts_local)
        group by all
        order by ts_local, fuel
        """,
        (start, end, list(zones)),
    )


# --- Market ----------------------------------------------------------------------------------


def market_days(start: date, end: date, zones: tuple[str, ...]) -> Query:
    """Per day, the parts of the Market KPIs, so that any period can be combined from days."""
    return (
        f"""
        with hours as ({_zone_hours()})
        select
            local_date,
            count(price) as priced_hours,
            sum(price) as price_sum,
            max(price) as price_max,
            arg_max(ts_utc, price) as dearest_hour,
            count(*) filter (where priced_zones >= 2) as spread_hours,
            count(*) filter (where priced_zones >= 2 and spread >= {CONGESTED_EUR_MWH})
                as congested_hours,
            sum(renewable_mw) as renewable_mwh,
            sum(generation_mw) as generation_mwh
        from hours
        group by local_date
        order by local_date
        """,
        (start, end, list(zones)),
    )


def market_steps(start: date, end: date, zones: tuple[str, ...], step: Grain) -> Query:
    """Price, the highest zonal spread, and residual load of the selected zones, per step."""
    return (
        f"""
        with hours as ({_zone_hours()})
        select
            time_bucket(interval '{step.interval}', ts_local) as ts_local,
            min(ts_utc) as ts_utc,
            avg(price) as price,
            max(spread) filter (where priced_zones >= 2) as spread,
            arg_max(dearest_zone, spread) filter (where priced_zones >= 2) as dearest_zone,
            arg_max(cheapest_zone, spread) filter (where priced_zones >= 2) as cheapest_zone,
            avg(residual_mw) as residual_mw
        from hours
        group by 1
        order by 1
        """,
        (start, end, list(zones)),
    )


def heatmap(start: date, end: date, zone: str) -> Query:
    """The mean price per hour of the day (Rome) and day; per week beyond WEEKLY_HEATMAP_DAYS."""
    weekly = (end - start).days + 1 > WEEKLY_HEATMAP_DAYS
    column = "date_trunc('week', local_date)" if weekly else "local_date"
    if zone == theme.ITALY:
        source, params = italy_prices(start, end)
        hours = f"select local_date, ts_local, price from ({source})"
    else:
        hours = f"""
            select local_date, ts_local, price_eur_mwh as price from {ZONE_HOURLY}
            where zone = ? and local_date between ? and ?
        """
        params = (zone, start, end)
    return (
        f"""
        select {column} as day, hour(ts_local) as hour, avg(price) as price, count(price) as hours
        from ({hours})
        where price is not null
        group by all
        order by day, hour
        """,
        params,
    )


def price_vs_renewables(start: date, end: date, zones: tuple[str, ...]) -> tuple[Query, Query]:
    """A sample of hours, and the median price per 5 pp of renewable share over all of them."""
    points = f"""
        with hours as ({_zone_hours()}),
        points as (
            select ts_utc, ts_local, price,
                renewable_mw / nullif(generation_mw, 0) as renewable_share
            from hours
            where price is not null and generation_mw > 0
        )
    """
    params = (start, end, list(zones))
    sample = (
        f"{points} select * from points using sample reservoir({SAMPLE} rows) repeatable (42)",
        params,
    )
    bins = (
        f"""{points}
        select
            least(floor(renewable_share * 20), 19) / 20 + 0.025 as renewable_share,
            count(*) as hours,
            median(price) as median,
            quantile_cont(price, 0.25) as q1,
            quantile_cont(price, 0.75) as q3
        from points
        group by 1
        having count(*) >= 5
        order by 1
        """,
        params,
    )
    return sample, bins


# --- Renewables ------------------------------------------------------------------------------


def renewable_days(start: date, end: date, zones: tuple[str, ...]) -> Query:
    """Per day, wind and solar energy and the generation they are a share of, in MWh."""
    return (
        f"""
        with hours as ({_zone_hours()})
        select
            local_date,
            sum(wind_mw) as wind_mwh,
            sum(solar_mw) as solar_mwh,
            sum(wind_solar_basis_mw) as generation_mwh,
            sum(wind_mw + solar_mw) filter (where wind_solar_basis_mw is not null)
                as wind_solar_mwh
        from hours
        group by local_date
        order by local_date
        """,
        (start, end, list(zones)),
    )


def weather_curve(start: date, end: date, zone: str, kind: str) -> tuple[Query, Query]:
    """Observed hours of a zone for a power-curve scatter: a sample, and the medians per bin.

    `kind` is wind (per 0.5 m/s at 100 m) or solar (per 50 W/m², daylight only).
    """
    x, y, width = {
        "wind": ("wind_speed_100m_ms", "wind_mw", 0.5),
        "solar": ("shortwave_radiation_wm2", "solar_mw", 50),
    }[kind]
    daylight = "and shortwave_radiation_wm2 > 0" if kind == "solar" else ""
    points = f"""
        with points as (
            select ts_utc, ts_local, {x} as weather, {y} as mw
            from {ZONE_HOURLY}
            where zone = ? and local_date between ? and ?
                and {x} is not null and {y} is not null {daylight}
        )
    """
    params = (zone, start, end)
    sample = (
        f"{points} select * from points using sample reservoir({SAMPLE} rows) repeatable (42)",
        params,
    )
    bins = (
        f"""{points}
        select
            floor(weather / {width}) * {width} + {width} / 2 as weather,
            count(*) as hours,
            median(mw) as median,
            quantile_cont(mw, 0.25) as q1,
            quantile_cont(mw, 0.75) as q3
        from points
        group by 1
        having count(*) >= 5
        order by 1
        """,
        params,
    )
    return sample, bins


def output_and_weather(start: date, end: date, zone: str, step: Grain) -> Query:
    """Wind and solar output with observed weather, and the day-ahead forecast after ERA5 ends."""
    return (
        f"""
        with observed_until as (
            select max(ts_utc) as last from {OBSERVED} where zone = ?
        ),
        output as (
            select ts_utc, wind_mw, solar_mw,
                wind_speed_100m_ms as wind_observed, shortwave_radiation_wm2 as radiation_observed
            from {ZONE_HOURLY}
            where zone = ? and local_date between ? and ?
        ),
        forecast as (
            select ts_utc,
                wind_speed_100m_ms as wind_forecast, shortwave_radiation_wm2 as radiation_forecast
            from {FORECAST}
            where zone = ? and lead_days = 1 and {ROME_DAY} between ? and ?
                and ts_utc >= (select last from observed_until)
        ),
        hours as (
            select coalesce(output.ts_utc, forecast.ts_utc) as ts_utc, output.* exclude (ts_utc),
                forecast.* exclude (ts_utc)
            from output
            full join forecast on output.ts_utc = forecast.ts_utc
        )
        select
            time_bucket(interval '{step.interval}', timezone('Europe/Rome', ts_utc)) as ts_local,
            min(ts_utc) as ts_utc,
            avg(wind_mw) as wind_mw,
            avg(solar_mw) as solar_mw,
            avg(wind_observed) as wind_observed,
            avg(radiation_observed) as radiation_observed,
            avg(wind_forecast) as wind_forecast,
            avg(radiation_forecast) as radiation_forecast,
            (select last from observed_until) as observed_until
        from hours
        group by 1
        order by 1
        """,
        (zone, zone, start, end, zone, start, end),
    )


# --- Meter fleet -----------------------------------------------------------------------------


def _meters_where() -> str:
    return f"{ROME_DAY} between ? and ? and list_contains(?, zone)"


def meter_days(start: date, end: date, zones: tuple[str, ...]) -> Query:
    """Per Rome day: the meters' energy in Wh, the inverters' output, and data-quality counts."""
    meter = "device_type = 'meter'"
    return (
        f"""
        select
            {ROME_DAY} as day,
            sum(import_wh) filter (where {meter}) as import_wh,
            sum(export_wh) filter (where {meter}) as export_wh,
            sum(net_wh) filter (where {meter}) as net_wh,
            sum(generation_wh) filter (where device_type = 'inverter') as generation_wh,
            sum(readings) as readings,
            sum(corrected_readings) as corrected_readings,
            sum(quarantined_readings) as quarantined_readings,
            sum(counter_resets) as counter_resets,
            max(ts_utc) as last_quarter
        from {METER_ENERGY}
        where {_meters_where()}
        group by day
        order by day
        """,
        (start, end, list(zones)),
    )


def meter_coverage(start: date, end: date, zones: tuple[str, ...]) -> Query:
    """The quarter-hours with meter data, for the minimum-data rules of the Meter fleet charts."""
    return (
        f"""
        select distinct ts_utc
        from {METER_ENERGY}
        where device_type = 'meter' and {_meters_where()}
        order by ts_utc
        """,
        (start, end, list(zones)),
    )


def meter_quarters(days: tuple[date, ...], zones: tuple[str, ...]) -> Query:
    """The meters' net import per quarter-hour on these days, for "so far today"."""
    return (
        f"""
        select {ROME_DAY} as day, timezone('Europe/Rome', ts_utc) as ts_local,
            sum(net_wh) as net_wh
        from {METER_ENERGY}
        where device_type = 'meter' and list_contains(?, {ROME_DAY}) and list_contains(?, zone)
        group by all
        order by ts_local
        """,
        (list(days), list(zones)),
    )


def meter_profile(start: date, end: date, zones: tuple[str, ...]) -> Query:
    """The fleet's mean net import per hour of the day, in kW, and its 10th to 90th percentile.

    Only complete hours (four quarter-hours) count, so a partly built day does not pull it down.
    """
    return (
        f"""
        with hours as (
            select
                {ROME_DAY} as day,
                hour(timezone('Europe/Rome', ts_utc)) as hour,
                sum(net_wh) / 1000 as kw,
                count(distinct ts_utc) as quarters
            from {METER_ENERGY}
            where device_type = 'meter' and {_meters_where()}
            group by day, hour
        )
        select hour, avg(kw) as mean_kw, quantile_cont(kw, 0.1) as p10_kw,
            quantile_cont(kw, 0.9) as p90_kw, count(*) as days
        from hours
        where quarters = 4
        group by hour
        order by hour
        """,
        (start, end, list(zones)),
    )


def meter_flows(start: date, end: date, zones: tuple[str, ...], step: Grain) -> Query:
    """The meters' import and export per step, as mean power in kW."""
    return (
        f"""
        select
            time_bucket(interval '{step.interval}', timezone('Europe/Rome', ts_utc)) as ts_local,
            min(ts_utc) as ts_utc,
            sum(import_wh) / 1000 / (count(distinct ts_utc) / 4) as import_kw,
            sum(export_wh) / 1000 / (count(distinct ts_utc) / 4) as export_kw
        from {METER_ENERGY}
        where device_type = 'meter' and {_meters_where()}
        group by 1
        order by 1
        """,
        (start, end, list(zones)),
    )


def clock_days(start: date, end: date, zones: tuple[str, ...]) -> Query:
    """Devices per clock status and UTC day."""
    return (
        f"""
        select day, clock_status, count(*) as devices
        from {METER_CLOCKS}
        where day between ? and ? and list_contains(?, zone)
        group by day, clock_status
        order by day, clock_status
        """,
        (start, end, list(zones)),
    )


def rejected_days(start: date, end: date) -> Query:
    """Rejected events per UTC day of arrival. They have no trusted zone, so all zones."""
    return (
        f"""
        select day, sum(events) as rejected
        from {METER_REJECTED}
        where day between ? and ?
        group by day
        order by day
        """,
        (start, end),
    )
