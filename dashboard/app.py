from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

import queries

st.set_page_config(page_title="Chicago taxi trips", page_icon="🚕", layout="wide")

LIGHT = {
    "series": ["#257de0", "#f47230"],
    "text_secondary": "#666666",
    "grid": "#e6e6e6",
}
DARK = {
    "series": ["#338ced", "#e76624"],
    "text_secondary": "#9c9c9c",
    "grid": "#2b2f36",
}
FLAG_LABELS = {
    "invalid_distance_trips": "Distance missing, 0 or over 100 miles",
    "inconsistent_amount_trips": "Total differs from its components",
    "unknown_pickup_trips": "Pickup area unknown",
    "invalid_duration_trips": "Duration missing, 0 or over 6 h",
    "implausible_speed_trips": "Faster than 80 mph",
    "invalid_end_trips": "End missing or before start",
    "amount_outlier_trips": "Fare or total of 1,000 USD or more",
}
GATE_LABELS = {
    "passed": "✅ **Quality gate passed**: reject and flag rates are within their limits.",
    "warned": "⚠️ **Quality gate breached**: limits were exceeded but not enforced on this run.",
}


def theme() -> dict:
    try:
        return DARK if st.context.theme.type == "dark" else LIGHT
    except AttributeError:
        return LIGHT


@st.cache_data(ttl=60, show_spinner=False)
def fetch(name: str, *args):
    conn = queries.connect(queries.DbConfig.from_env())
    try:
        return getattr(queries, name)(conn, *args)
    finally:
        conn.close()


def frame(rows: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    for column in df.columns:
        if any(isinstance(value, Decimal) for value in df[column]):
            df[column] = df[column].astype(float)
    return df


def chart_config(chart: alt.Chart, colors: dict) -> alt.Chart:
    return chart.configure_axis(
        gridColor=colors["grid"], domain=False, tickColor=colors["grid"], labelFontSize=12
    ).configure_view(strokeWidth=0)


def line_over_time(df: pd.DataFrame, field: str, title: str, fmt: str, colors: dict):
    base = alt.Chart(df).encode(x=alt.X("trip_date:T", title=None, axis=alt.Axis(format="%b %d")))
    hover = alt.selection_point(fields=["trip_date"], nearest=True, on="pointerover", empty=False)
    line = base.mark_line(strokeWidth=2, color=colors["series"][0]).encode(
        y=alt.Y(f"{field}:Q", title=None, axis=alt.Axis(format=fmt))
    )
    points = (
        base.mark_point(size=80, filled=True, color=colors["series"][0])
        .encode(
            y=f"{field}:Q",
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=[
                alt.Tooltip("trip_date:T", title="Day", format="%a %b %d, %Y"),
                alt.Tooltip(f"{field}:Q", title=title, format=fmt),
            ],
        )
        .add_params(hover)
    )
    rule = base.mark_rule(color=colors["grid"], strokeWidth=1).encode(
        opacity=alt.condition(hover, alt.value(1), alt.value(0))
    )
    return chart_config((line + rule + points).properties(height=220), colors)


def ranked_bars(df: pd.DataFrame, category: str, value: str, fmt: str, tooltip: list, colors: dict):
    chart = (
        alt.Chart(df)
        .mark_bar(color=colors["series"][0], cornerRadiusEnd=4, height={"band": 0.7})
        .encode(
            y=alt.Y(f"{category}:N", sort="-x", title=None, axis=alt.Axis(labelLimit=220)),
            x=alt.X(f"{value}:Q", title=None, axis=alt.Axis(format=fmt)),
            tooltip=tooltip,
        )
        .properties(height=max(120, 28 * len(df)))
    )
    return chart_config(chart, colors)


def hourly_lines(df: pd.DataFrame, colors: dict):
    domain = ["Weekday", "Weekend"]
    color = alt.Color(
        "day_type:N",
        scale=alt.Scale(domain=domain, range=colors["series"]),
        legend=alt.Legend(title=None, orient="top"),
    )
    base = alt.Chart(df).encode(
        x=alt.X(
            "pickup_hour:Q",
            title="Pickup hour",
            scale=alt.Scale(domain=[0, 23], nice=False),
            axis=alt.Axis(grid=False, values=list(range(0, 24, 2))),
        ),
        y=alt.Y("avg_trips_per_day:Q", title=None),
        color=color,
    )
    hover = alt.selection_point(fields=["pickup_hour"], nearest=True, on="pointerover", empty=False)
    lines = base.mark_line(strokeWidth=2)
    points = (
        base.mark_point(size=80, filled=True)
        .encode(
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=[
                alt.Tooltip("day_type:N", title="Days"),
                alt.Tooltip("pickup_hour:Q", title="Hour"),
                alt.Tooltip("avg_trips_per_day:Q", title="Trips per day", format=",.0f"),
            ],
        )
        .add_params(hover)
    )
    wide = df.pivot(index="pickup_hour", columns="day_type", values="avg_trips_per_day")
    widest = (wide.max(axis=1) - wide.min(axis=1)).idxmax() if wide.shape[1] > 1 else wide.index[0]
    ends = (
        alt.Chart(df[df["pickup_hour"] == widest])
        .mark_text(dy=-12, fontSize=12, color=colors["text_secondary"])
        .encode(x="pickup_hour:Q", y="avg_trips_per_day:Q", text="day_type:N")
    )
    return chart_config((lines + points + ends).properties(height=260), colors)


def money(value) -> str:
    return "–" if value is None else f"${float(value):,.0f}"


def dollars(value) -> str:
    return "–" if value is None else f"${float(value):,.2f}"


def number(value, digits: int = 0, suffix: str = "") -> str:
    return "–" if value is None else f"{float(value):,.{digits}f}{suffix}"


def delta(current, previous, digits: int = 1) -> str | None:
    if current is None or previous in (None, 0):
        return None
    return f"{(float(current) / float(previous) - 1) * 100:+.{digits}f}% vs previous period"


def kpi_row(current: dict, previous: dict | None) -> None:
    prev = previous or {}
    tiles = [
        ("Trips", number(current["trips"]), "trips"),
        ("Revenue", money(current["revenue_usd"]), "revenue_usd"),
        ("Revenue/trip", dollars(current["avg_revenue_per_trip_usd"]), "avg_revenue_per_trip_usd"),
        ("Average duration", number(current["avg_trip_minutes"], 1, " min"), "avg_trip_minutes"),
        ("Average distance", number(current["avg_trip_miles"], 1, " mi"), "avg_trip_miles"),
    ]
    for column, (label, value, key) in zip(st.columns(len(tiles)), tiles, strict=True):
        column.metric(label, value, delta(current[key], prev.get(key)), delta_color="off")


def quality_section(colors: dict) -> None:
    st.subheader("Data quality")
    report = fetch("latest_silver_quality")
    if report is None:
        st.info("No silver quality report published yet.")
        return
    ok = report["status"] == "ok"
    label = "✅ Reconciled" if ok else "⚠️ Not reconciled"
    runs = fetch("pipeline_runs")
    run = next((r for r in runs if r["run_id"] == report["run_id"]), None)
    if run is not None:
        last_day = run["window_end"] - timedelta(days=1)
        st.caption(
            f"Latest run `{report['run_id']}`, covering {run['window_start']:%b %d, %Y} "
            f"to {last_day:%b %d, %Y}. These figures describe that run, "
            "not the dates picked above."
        )
    left, right = st.columns([1, 2])
    with left:
        st.markdown(f"**{label}**: bronze = clean + rejected on every day of the run.")
        gate = run.get("quality_gate_status") if run else None
        st.markdown(GATE_LABELS.get(gate, "Quality gate: not recorded for this run."))
        st.metric("Rows downloaded", number(report["bronze_rows"]))
        st.metric("Rejected", number(report["rejected_rows"]))
        st.caption(f"{float(report['reject_rate'] or 0):.3%} of downloaded rows")
    clean = float(report["clean_rows"] or 0)
    flags = pd.DataFrame(
        [
            {
                "rule": FLAG_LABELS[key],
                "trips": report[key],
                "share": (report[key] or 0) / clean if clean else 0,
            }
            for key in FLAG_LABELS
        ]
    )
    with right:
        st.markdown("**Flagged but kept**: share of clean trips each quality flag marks")
        st.altair_chart(
            ranked_bars(
                flags,
                "rule",
                "share",
                ".1%",
                [
                    alt.Tooltip("rule:N", title="Flag"),
                    alt.Tooltip("trips:Q", title="Trips", format=","),
                    alt.Tooltip("share:Q", title="Share of clean trips", format=".2%"),
                ],
                colors,
            ),
            use_container_width=True,
        )
    with st.expander("Table view and recent runs"):
        st.dataframe(flags, hide_index=True, width="stretch")
        st.dataframe(frame(fetch("pipeline_runs")), hide_index=True, width="stretch")


def main() -> None:
    colors = theme()
    st.title("Chicago taxi trips")
    try:
        cover = fetch("coverage")
    except psycopg2.OperationalError as exc:
        st.error(f"Cannot reach the analytics database: {exc}")
        st.stop()
    except psycopg2.errors.UndefinedTable:
        st.info("Nothing published yet. Run `make run` and refresh this page.")
        st.stop()
    if not cover["days"]:
        st.info("Nothing published yet. Run `make run` and refresh this page.")
        st.stop()

    first, last = cover["first_trip_date"], cover["last_trip_date"]
    st.caption(
        f"{cover['days']} published days, {first:%b %d, %Y} to {last:%b %d, %Y}. "
        f"Last refresh {cover['last_published_at']:%Y-%m-%d %H:%M} UTC. "
        "Times are Chicago local time; only clean trips are counted."
    )
    picked = st.date_input("Trip dates", value=(first, last), min_value=first, max_value=last)
    if not isinstance(picked, tuple) or len(picked) != 2:
        st.stop()
    start, end = picked[0], picked[1] + timedelta(days=1)
    span = end - start
    previous = None
    if start - span >= first:
        previous = fetch("kpis", start - span, start)

    current = fetch("kpis", start, end)
    if not current["days"]:
        st.info("No published day in this range. Pick dates inside a published window.")
        quality_section(colors)
        return
    kpi_row(current, previous)
    if previous is None:
        st.caption("Deltas appear when the period before the selection is also published.")

    days = frame(fetch("daily", start, end))
    left, right = st.columns(2)
    with left:
        st.markdown("**Trips per day**")
        st.altair_chart(
            line_over_time(days, "trips", "Trips", ",.0f", colors), use_container_width=True
        )
    with right:
        st.markdown("**Revenue per day** (sum of trip totals, USD)")
        st.altair_chart(
            line_over_time(days, "revenue_usd", "Revenue", "$,.0f", colors),
            use_container_width=True,
        )

    left, right = st.columns(2)
    zones = frame(fetch("top_zones", start, end, 10))
    with left:
        st.markdown("**Top 10 pickup zones** by trips (community areas)")
        st.altair_chart(
            ranked_bars(
                zones,
                "pickup_zone",
                "trips",
                ",.0f",
                [
                    alt.Tooltip("pickup_rank:Q", title="Rank"),
                    alt.Tooltip("pickup_zone:N", title="Zone"),
                    alt.Tooltip("trips:Q", title="Trips", format=","),
                    alt.Tooltip("share_of_known_trips:Q", title="Share", format=".1%"),
                    alt.Tooltip("revenue_usd:Q", title="Revenue", format="$,.0f"),
                    alt.Tooltip("avg_trip_minutes:Q", title="Avg minutes", format=".1f"),
                ],
                colors,
            ),
            use_container_width=True,
        )
    payments = frame(fetch("payment_mix", start, end))
    with right:
        st.markdown("**Payment types** by share of trips")
        st.altair_chart(
            ranked_bars(
                payments,
                "payment_type",
                "trip_share",
                ".0%",
                [
                    alt.Tooltip("payment_type:N", title="Payment type"),
                    alt.Tooltip("trips:Q", title="Trips", format=","),
                    alt.Tooltip("trip_share:Q", title="Share of trips", format=".1%"),
                    alt.Tooltip("tip_to_fare_ratio:Q", title="Tips / fare", format=".1%"),
                ],
                colors,
            ),
            use_container_width=True,
        )

    hourly = frame(fetch("hourly_profile", start, end))
    st.markdown("**Trips per day by pickup hour**, weekdays and weekends")
    st.altair_chart(hourly_lines(hourly, colors), use_container_width=True)

    with st.expander("Table view"):
        st.dataframe(days, hide_index=True, width="stretch")
        st.dataframe(zones, hide_index=True, width="stretch")
        st.dataframe(payments, hide_index=True, width="stretch")
        st.dataframe(
            hourly.pivot(index="pickup_hour", columns="day_type", values="avg_trips_per_day"),
            width="stretch",
        )

    quality_section(colors)


main()
