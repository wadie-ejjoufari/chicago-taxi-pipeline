from __future__ import annotations

from dataclasses import dataclass

from taxi_pipeline.publish.tables import IDENTIFIER, Catalog
from taxi_pipeline.silver.transform import (
    AMOUNT_OUTLIER_USD,
    AMOUNT_TOLERANCE_USD,
    MAX_SPEED_MPH,
    MAX_TRIP_MILES,
    MAX_TRIP_SECONDS,
)

WEEKEND = "extract(isodow FROM {alias}trip_date) >= 6"
MAX_HOURS = MAX_TRIP_SECONDS // 3600


@dataclass(frozen=True)
class View:
    name: str
    comment: str
    sql: str
    columns: dict[str, str]


TRIP_DATE = "Trip start date, Chicago local time (the source timestamps carry no time zone)."
IS_WEEKEND = "True on Saturday and Sunday."
TRIPS = "Clean trips (silver rows that passed every reject rule)."
REVENUE = "Sum of trip_total in USD, every clean trip included."
AVG_REVENUE = "Average trip_total in USD over trips that have a total."
AVG_MINUTES = (
    f"Average duration in minutes, over trips with a duration between 1 second and {MAX_HOURS} h."
)
AVG_MILES = (
    f"Average distance in miles, over trips with a distance above 0 and up to {MAX_TRIP_MILES:g}."
)
DURATION_TRIPS = "Trips used for avg_trip_minutes."
DISTANCE_TRIPS = "Trips used for avg_trip_miles."
TIP_TO_FARE = "tips_usd / fare_usd; cash tips are rarely recorded, so read it per payment type."
ZONE = "Pickup community area name, or Unknown when the area is missing or outside 1-77."
AREA = "Pickup community area number (1-77); null for Unknown."

VIEWS: tuple[View, ...] = (
    View(
        name="daily_kpis",
        comment="One row per day: volume, revenue and trip-length KPIs of clean trips.",
        sql="""
SELECT d.trip_date,
       to_char(d.trip_date::timestamp, 'Dy') AS day_name,
       {weekend_d} AS is_weekend,
       date_trunc('week', d.trip_date::timestamp)::date AS week_start,
       date_trunc('month', d.trip_date::timestamp)::date AS month_start,
       d.trips,
       d.revenue_usd,
       d.revenue_excl_outliers_usd,
       d.avg_revenue_per_trip_usd,
       d.fare_usd,
       d.tips_usd,
       d.tolls_usd,
       d.extras_usd,
       round(d.tips_usd / nullif(d.fare_usd, 0), 4) AS tip_to_fare_ratio,
       round(d.avg_trip_minutes::numeric, 2) AS avg_trip_minutes,
       round(d.avg_trip_miles::numeric, 2) AS avg_trip_miles,
       d.duration_trips,
       d.distance_trips,
       d.trips_missing_total,
       d.amount_outlier_trips,
       d.unknown_pickup_trips
FROM {mart}.agg_daily d""",
        columns={
            "trip_date": TRIP_DATE,
            "day_name": "Abbreviated day name (Mon..Sun).",
            "is_weekend": IS_WEEKEND,
            "week_start": "Monday of the ISO week.",
            "month_start": "First day of the month.",
            "trips": TRIPS,
            "revenue_usd": REVENUE,
            "revenue_excl_outliers_usd": (
                f"revenue_usd without trips with a fare or total >= {AMOUNT_OUTLIER_USD} USD."
            ),
            "avg_revenue_per_trip_usd": AVG_REVENUE,
            "fare_usd": "Sum of fares in USD.",
            "tips_usd": "Sum of tips in USD.",
            "tolls_usd": "Sum of tolls in USD.",
            "extras_usd": "Sum of extras in USD.",
            "tip_to_fare_ratio": TIP_TO_FARE,
            "avg_trip_minutes": AVG_MINUTES,
            "avg_trip_miles": AVG_MILES,
            "duration_trips": DURATION_TRIPS,
            "distance_trips": DISTANCE_TRIPS,
            "trips_missing_total": "Trips without a trip_total (in trips, not in revenue).",
            "amount_outlier_trips": f"Trips with a fare or total >= {AMOUNT_OUTLIER_USD} USD.",
            "unknown_pickup_trips": "Trips whose pickup community area is missing or outside 1-77.",
        },
    ),
    View(
        name="zone_daily",
        comment="One row per day and pickup zone, with the day's rank among known zones.",
        sql="""
SELECT z.trip_date,
       {weekend_z} AS is_weekend,
       z.pickup_community_area,
       z.pickup_zone,
       z.pickup_rank,
       round(z.trip_share::numeric, 4) AS trip_share,
       z.trips,
       z.revenue_usd,
       z.avg_revenue_per_trip_usd,
       round(z.avg_trip_minutes::numeric, 2) AS avg_trip_minutes,
       z.duration_trips
FROM {mart}.agg_zone_daily z""",
        columns={
            "trip_date": TRIP_DATE,
            "is_weekend": IS_WEEKEND,
            "pickup_community_area": AREA,
            "pickup_zone": ZONE,
            "pickup_rank": "Rank by trips among known zones that day (ties share a rank).",
            "trip_share": "Share of the day's trips, Unknown included in the denominator.",
            "trips": TRIPS,
            "revenue_usd": REVENUE,
            "avg_revenue_per_trip_usd": AVG_REVENUE,
            "avg_trip_minutes": AVG_MINUTES,
            "duration_trips": DURATION_TRIPS,
        },
    ),
    View(
        name="top_pickup_zones",
        comment="Known pickup zones ranked by trips over every published day.",
        sql="""
SELECT rank() OVER (ORDER BY sum(z.trips) DESC) AS pickup_rank,
       z.pickup_community_area,
       z.pickup_zone,
       sum(z.trips) AS trips,
       sum(z.revenue_usd) AS revenue_usd,
       round(sum(z.trips)::numeric / sum(sum(z.trips)) OVER (), 4) AS share_of_known_trips,
       round((sum(z.avg_trip_minutes * z.duration_trips)
              / nullif(sum(z.duration_trips), 0))::numeric, 2) AS avg_trip_minutes,
       min(z.trip_date) AS first_trip_date,
       max(z.trip_date) AS last_trip_date
FROM {mart}.agg_zone_daily z
WHERE z.pickup_community_area IS NOT NULL
GROUP BY z.pickup_community_area, z.pickup_zone""",
        columns={
            "pickup_rank": "Rank by trips over the whole published period (ties share a rank).",
            "pickup_community_area": AREA,
            "pickup_zone": "Pickup community area name.",
            "trips": TRIPS,
            "revenue_usd": REVENUE,
            "share_of_known_trips": "Share of all trips with a known pickup zone.",
            "avg_trip_minutes": AVG_MINUTES + " Weighted by duration_trips across days.",
            "first_trip_date": "First published day with trips from this zone.",
            "last_trip_date": "Last published day with trips from this zone.",
        },
    ),
    View(
        name="hourly",
        comment="One row per day and pickup hour (0-23, local time).",
        sql="""
SELECT h.trip_date,
       {weekend_h} AS is_weekend,
       h.pickup_hour,
       h.trips,
       h.revenue_usd,
       round(h.avg_trip_minutes::numeric, 2) AS avg_trip_minutes,
       h.duration_trips,
       round(h.avg_trip_miles::numeric, 2) AS avg_trip_miles,
       h.distance_trips
FROM {mart}.agg_hourly h""",
        columns={
            "trip_date": TRIP_DATE,
            "is_weekend": IS_WEEKEND,
            "pickup_hour": "Trip start hour, 0-23 local time; 2 am is absent on DST spring days.",
            "trips": TRIPS,
            "revenue_usd": REVENUE,
            "avg_trip_minutes": AVG_MINUTES,
            "duration_trips": DURATION_TRIPS,
            "avg_trip_miles": AVG_MILES,
            "distance_trips": DISTANCE_TRIPS,
        },
    ),
    View(
        name="hourly_profile",
        comment="Average trips per day by pickup hour, weekdays and weekends apart.",
        sql="""
WITH day_counts AS (
    SELECT {weekend_d} AS is_weekend, count(*) AS days
    FROM {mart}.agg_daily d
    GROUP BY 1
)
SELECT c.is_weekend,
       h.pickup_hour,
       c.days,
       sum(h.trips) AS trips,
       round(sum(h.trips)::numeric / c.days, 1) AS avg_trips_per_day,
       sum(h.revenue_usd) AS revenue_usd,
       round((sum(h.avg_trip_minutes * h.duration_trips)
              / nullif(sum(h.duration_trips), 0))::numeric, 2) AS avg_trip_minutes
FROM {mart}.agg_hourly h
JOIN day_counts c ON c.is_weekend = ({weekend_h})
GROUP BY c.is_weekend, h.pickup_hour, c.days""",
        columns={
            "is_weekend": IS_WEEKEND,
            "pickup_hour": "Hour of trip start, 0-23 local time.",
            "days": "Published days of this day type (the denominator).",
            "trips": TRIPS,
            "avg_trips_per_day": "trips / days.",
            "revenue_usd": REVENUE,
            "avg_trip_minutes": AVG_MINUTES + " Weighted by duration_trips across days.",
        },
    ),
    View(
        name="payment_daily",
        comment="One row per day and payment type.",
        sql="""
SELECT p.trip_date,
       p.payment_type,
       p.trips,
       round(p.trips::numeric / sum(p.trips) OVER (PARTITION BY p.trip_date), 4) AS trip_share,
       p.revenue_usd,
       p.fare_usd,
       p.tips_usd,
       round(p.tips_usd / nullif(p.fare_usd, 0), 4) AS tip_to_fare_ratio
FROM {mart}.agg_payment_daily p""",
        columns={
            "trip_date": TRIP_DATE,
            "payment_type": "Payment type as reported by the source; Unknown when missing.",
            "trips": TRIPS,
            "trip_share": "Share of the day's trips.",
            "revenue_usd": REVENUE,
            "fare_usd": "Sum of fares in USD.",
            "tips_usd": "Sum of tips in USD.",
            "tip_to_fare_ratio": TIP_TO_FARE,
        },
    ),
    View(
        name="silver_quality_runs",
        comment="Silver quality report of each run: reconciliation and soft-flag counts.",
        sql="""
SELECT q.run_id,
       q.status,
       q.generated_at,
       (q.report -> 'totals' ->> 'bronze')::bigint AS bronze_rows,
       (q.report -> 'totals' ->> 'clean')::bigint AS clean_rows,
       (q.report -> 'totals' ->> 'rejected')::bigint AS rejected_rows,
       round((q.report -> 'totals' ->> 'rejected')::numeric
             / nullif((q.report -> 'totals' ->> 'bronze')::numeric, 0), 6) AS reject_rate,
       (q.report -> 'flags' -> 'is_duration_valid' ->> 'false')::bigint AS invalid_duration_trips,
       (q.report -> 'flags' -> 'is_distance_valid' ->> 'false')::bigint AS invalid_distance_trips,
       (q.report -> 'flags' -> 'is_end_valid' ->> 'false')::bigint AS invalid_end_trips,
       (q.report -> 'flags' -> 'is_speed_plausible' ->> 'false')::bigint AS implausible_speed_trips,
       (q.report -> 'flags' -> 'is_amount_outlier' ->> 'true')::bigint AS amount_outlier_trips,
       (q.report -> 'flags' -> 'is_amount_consistent' ->> 'false')::bigint
           AS inconsistent_amount_trips,
       (q.report -> 'flags' -> 'is_pickup_area_known' ->> 'false')::bigint
           AS unknown_pickup_trips
FROM {ops}.quality_reports q
WHERE q.layer = 'silver'""",
        columns={
            "run_id": "Airflow run id.",
            "status": "ok when bronze = clean + rejected for every day of the window.",
            "generated_at": "When the silver job wrote the report (UTC).",
            "bronze_rows": "Rows downloaded from the source for the window.",
            "clean_rows": "Rows kept in silver.",
            "rejected_rows": "Rows sent to the rejects table (invalid or duplicate).",
            "reject_rate": "rejected_rows / bronze_rows.",
            "invalid_duration_trips": f"Trips with no duration, 0 s, or more than {MAX_HOURS} h.",
            "invalid_distance_trips": (
                f"Clean trips with no distance, 0 miles, or more than {MAX_TRIP_MILES:g} miles."
            ),
            "invalid_end_trips": "Clean trips with no end time or an end before the start.",
            "implausible_speed_trips": (
                f"Clean trips faster than {MAX_SPEED_MPH:g} mph (valid duration and distance only)."
            ),
            "amount_outlier_trips": f"Trips with a fare or total >= {AMOUNT_OUTLIER_USD} USD.",
            "inconsistent_amount_trips": (
                "Clean trips whose total differs from fare + tips + tolls + extras by more than "
                f"{AMOUNT_TOLERANCE_USD} USD (mostly a constant 0.50 USD on card and mobile)."
            ),
            "unknown_pickup_trips": "Trips whose pickup community area is missing or outside 1-77.",
        },
    ),
    View(
        name="pipeline_runs",
        comment="Each publish to Postgres, with the silver, gate and gold status of that run.",
        sql="""
SELECT p.run_id,
       p.window_start,
       p.window_end,
       p.published_at,
       (p.row_counts ->> 'agg_daily')::integer AS published_days,
       s.status AS silver_status,
       q.status AS quality_gate_status,
       g.status AS gold_status
FROM {ops}.publish_runs p
LEFT JOIN {ops}.quality_reports s ON s.run_id = p.run_id AND s.layer = 'silver'
LEFT JOIN {ops}.quality_reports q ON q.run_id = p.run_id AND q.layer = 'gate'
LEFT JOIN {ops}.quality_reports g ON g.run_id = p.run_id AND g.layer = 'gold'""",
        columns={
            "run_id": "Airflow run id.",
            "window_start": "First day of the run window.",
            "window_end": "Day after the last day of the run window (exclusive).",
            "published_at": "When the publish transaction committed (UTC).",
            "published_days": "Days of the window that had trips.",
            "silver_status": "Status of the silver report of the run.",
            "quality_gate_status": "passed, or warned when breaches were logged without failing.",
            "gold_status": "Status of the gold report of the run.",
        },
    ),
    View(
        name="data_coverage",
        comment="Single row: which days are published and when the data was last refreshed.",
        sql="""
SELECT min(d.trip_date) AS first_trip_date,
       max(d.trip_date) AS last_trip_date,
       count(*) AS days,
       coalesce(sum(d.trips), 0) AS trips,
       coalesce(sum(d.revenue_usd), 0) AS revenue_usd,
       (SELECT max(p.published_at) FROM {ops}.publish_runs p) AS last_published_at
FROM {mart}.agg_daily d""",
        columns={
            "first_trip_date": "First published day.",
            "last_trip_date": "Last published day.",
            "days": "Published days (gaps are possible when windows are not contiguous).",
            "trips": TRIPS,
            "revenue_usd": REVENUE,
            "last_published_at": "Last publish to Postgres (UTC).",
        },
    ),
)


def _render(sql: str, catalog: Catalog) -> str:
    return sql.format(
        mart=catalog.mart,
        ops=catalog.ops,
        weekend_d=WEEKEND.format(alias="d."),
        weekend_z=WEEKEND.format(alias="z."),
        weekend_h=WEEKEND.format(alias="h."),
    ).strip()


def semantic_statements(catalog: Catalog, reader: str | None) -> list[tuple[str, tuple]]:
    if reader is not None and not IDENTIFIER.fullmatch(reader):
        raise ValueError(f"invalid reader role name: {reader!r}")
    statements: list[tuple[str, tuple]] = [
        (f"CREATE SCHEMA IF NOT EXISTS {catalog.bi}", ()),
        (f"REVOKE ALL ON SCHEMA {catalog.bi} FROM PUBLIC", ()),
    ]
    for view in VIEWS:
        target = f"{catalog.bi}.{view.name}"
        statements.append((f"DROP VIEW IF EXISTS {target}", ()))
        statements.append((f"CREATE VIEW {target} AS\n{_render(view.sql, catalog)}", ()))
        statements.append((f"COMMENT ON VIEW {target} IS %s", (view.comment,)))
        statements += [
            (f"COMMENT ON COLUMN {target}.{column} IS %s", (text,))
            for column, text in view.columns.items()
        ]
    if reader:
        statements.append((f'GRANT USAGE ON SCHEMA {catalog.bi} TO "{reader}"', ()))
        statements.append((f'GRANT SELECT ON ALL TABLES IN SCHEMA {catalog.bi} TO "{reader}"', ()))
    return statements
