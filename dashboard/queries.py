from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import date

import psycopg2

SCHEMA = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


@dataclass(frozen=True)
class DbConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> DbConfig:
        return cls(
            host=os.environ.get("BI_DB_HOST", "postgres"),
            port=int(os.environ.get("BI_DB_PORT", "5432")),
            dbname=os.environ.get("BI_DB_NAME", "analytics"),
            user=os.environ.get("BI_DB_USER", "bi_reader"),
            password=os.environ.get("BI_DB_PASSWORD", "bi_reader"),
        )


def connect(config: DbConfig):
    return psycopg2.connect(
        host=config.host,
        port=config.port,
        dbname=config.dbname,
        user=config.user,
        password=config.password,
        connect_timeout=5,
        application_name="taxi-dashboard",
        options="-c default_transaction_read_only=on",
    )


def _rows(conn, sql: str, params: tuple = ()) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        names = [column.name for column in cur.description]
        return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


def _schema(schema: str) -> str:
    if not SCHEMA.fullmatch(schema):
        raise ValueError(f"invalid schema name: {schema!r}")
    return schema


def coverage(conn, schema: str = "bi") -> dict:
    return _rows(conn, f"SELECT * FROM {_schema(schema)}.data_coverage")[0]


def kpis(conn, start: date, end: date, schema: str = "bi") -> dict:
    return _rows(
        conn,
        f"""
SELECT count(*) AS days,
       coalesce(sum(trips), 0) AS trips,
       coalesce(sum(revenue_usd), 0) AS revenue_usd,
       sum(revenue_usd) / nullif(sum(trips - trips_missing_total), 0) AS avg_revenue_per_trip_usd,
       sum(avg_trip_minutes * duration_trips) / nullif(sum(duration_trips), 0) AS avg_trip_minutes,
       sum(avg_trip_miles * distance_trips) / nullif(sum(distance_trips), 0) AS avg_trip_miles,
       sum(tips_usd) / nullif(sum(fare_usd), 0) AS tip_to_fare_ratio
FROM {_schema(schema)}.daily_kpis
WHERE trip_date >= %s AND trip_date < %s""",
        (start, end),
    )[0]


def daily(conn, start: date, end: date, schema: str = "bi") -> list[dict]:
    return _rows(
        conn,
        f"""
SELECT trip_date, day_name, is_weekend, trips, revenue_usd, avg_revenue_per_trip_usd,
       avg_trip_minutes, avg_trip_miles
FROM {_schema(schema)}.daily_kpis
WHERE trip_date >= %s AND trip_date < %s
ORDER BY trip_date""",
        (start, end),
    )


def top_zones(conn, start: date, end: date, limit: int = 10, schema: str = "bi") -> list[dict]:
    return _rows(
        conn,
        f"""
SELECT rank() OVER (ORDER BY sum(trips) DESC) AS pickup_rank,
       pickup_zone,
       sum(trips) AS trips,
       sum(revenue_usd) AS revenue_usd,
       sum(trips)::numeric / sum(sum(trips)) OVER () AS share_of_known_trips,
       sum(avg_trip_minutes * duration_trips) / nullif(sum(duration_trips), 0)
           AS avg_trip_minutes
FROM {_schema(schema)}.zone_daily
WHERE trip_date >= %s AND trip_date < %s AND pickup_community_area IS NOT NULL
GROUP BY pickup_zone
ORDER BY trips DESC, pickup_zone
LIMIT %s""",
        (start, end, limit),
    )


def hourly_profile(conn, start: date, end: date, schema: str = "bi") -> list[dict]:
    bi = _schema(schema)
    return _rows(
        conn,
        f"""
WITH day_counts AS (
    SELECT is_weekend, count(*) AS days
    FROM {bi}.daily_kpis
    WHERE trip_date >= %s AND trip_date < %s
    GROUP BY is_weekend
)
SELECT c.is_weekend,
       CASE WHEN c.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
       h.pickup_hour,
       c.days,
       sum(h.trips)::numeric / c.days AS avg_trips_per_day
FROM {bi}.hourly h
JOIN day_counts c ON c.is_weekend = h.is_weekend
WHERE h.trip_date >= %s AND h.trip_date < %s
GROUP BY c.is_weekend, h.pickup_hour, c.days
ORDER BY c.is_weekend, h.pickup_hour""",
        (start, end, start, end),
    )


def payment_mix(conn, start: date, end: date, schema: str = "bi") -> list[dict]:
    return _rows(
        conn,
        f"""
SELECT payment_type,
       sum(trips) AS trips,
       sum(trips)::numeric / sum(sum(trips)) OVER () AS trip_share,
       sum(revenue_usd) AS revenue_usd,
       sum(tips_usd) / nullif(sum(fare_usd), 0) AS tip_to_fare_ratio
FROM {_schema(schema)}.payment_daily
WHERE trip_date >= %s AND trip_date < %s
GROUP BY payment_type
ORDER BY trips DESC, payment_type""",
        (start, end),
    )


def latest_silver_quality(conn, schema: str = "bi") -> dict | None:
    rows = _rows(
        conn,
        f"SELECT * FROM {_schema(schema)}.silver_quality_runs ORDER BY generated_at DESC LIMIT 1",
    )
    return rows[0] if rows else None


def pipeline_runs(conn, limit: int = 10, schema: str = "bi") -> list[dict]:
    return _rows(
        conn,
        f"SELECT * FROM {_schema(schema)}.pipeline_runs ORDER BY published_at DESC LIMIT %s",
        (limit,),
    )
