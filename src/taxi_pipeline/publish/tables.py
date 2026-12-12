from __future__ import annotations

import re
from dataclasses import dataclass

MONEY = "numeric(18,2) NOT NULL"
COUNT = "bigint NOT NULL"
IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

METRIC_COLUMNS: tuple[tuple[str, str], ...] = (
    ("trips", COUNT),
    ("revenue_usd", MONEY),
    ("revenue_excl_outliers_usd", MONEY),
    ("fare_usd", MONEY),
    ("tips_usd", MONEY),
    ("tolls_usd", MONEY),
    ("extras_usd", MONEY),
    ("avg_revenue_per_trip_usd", "numeric(10,2)"),
    ("trips_missing_total", COUNT),
    ("duration_trips", COUNT),
    ("avg_trip_minutes", "double precision"),
    ("distance_trips", COUNT),
    ("avg_trip_miles", "double precision"),
    ("amount_outlier_trips", COUNT),
    ("unknown_pickup_trips", COUNT),
)


@dataclass(frozen=True)
class Catalog:
    mart: str = "mart"
    ops: str = "ops"
    bi: str = "bi"

    def __post_init__(self) -> None:
        for schema in (self.mart, self.ops, self.bi):
            if not IDENTIFIER.fullmatch(schema):
                raise ValueError(f"invalid schema name: {schema!r}")


@dataclass(frozen=True)
class MartTable:
    name: str
    columns: tuple[tuple[str, str], ...]
    constraints: tuple[str, ...]
    by_day: bool = True

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(name for name, _ in self.columns)


def _day_mart(name: str, keys: tuple[tuple[str, str], ...], unique: str) -> MartTable:
    return MartTable(
        name=name,
        columns=(("trip_date", "date NOT NULL"), *keys, *METRIC_COLUMNS),
        constraints=(unique,),
    )


MARTS: tuple[MartTable, ...] = (
    MartTable(
        name="dim_zone",
        columns=(
            ("community_area", "smallint PRIMARY KEY"),
            ("name", "text NOT NULL UNIQUE"),
            ("official_name", "text NOT NULL"),
        ),
        constraints=(),
        by_day=False,
    ),
    _day_mart("agg_daily", (), "PRIMARY KEY (trip_date)"),
    _day_mart(
        "agg_zone_daily",
        (
            ("pickup_community_area", "smallint REFERENCES {mart}.dim_zone (community_area)"),
            ("pickup_zone", "text NOT NULL"),
            ("pickup_rank", "integer"),
            ("trip_share", "double precision NOT NULL"),
        ),
        "UNIQUE NULLS NOT DISTINCT (trip_date, pickup_community_area)",
    ),
    _day_mart(
        "agg_hourly",
        (("pickup_hour", "smallint NOT NULL CHECK (pickup_hour BETWEEN 0 AND 23)"),),
        "PRIMARY KEY (trip_date, pickup_hour)",
    ),
    _day_mart(
        "agg_payment_daily",
        (("payment_type", "text NOT NULL"),),
        "PRIMARY KEY (trip_date, payment_type)",
    ),
)

MARTS_BY_NAME = {table.name: table for table in MARTS}

OPS_TABLES: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "quality_reports",
        (
            "layer text NOT NULL",
            "run_id text NOT NULL",
            "status text NOT NULL",
            "generated_at timestamptz NOT NULL",
            "report jsonb NOT NULL",
            "published_at timestamptz NOT NULL DEFAULT now()",
            "PRIMARY KEY (layer, run_id)",
        ),
    ),
    (
        "publish_runs",
        (
            "run_id text PRIMARY KEY",
            "window_start date NOT NULL",
            "window_end date NOT NULL",
            "row_counts jsonb NOT NULL",
            "published_at timestamptz NOT NULL DEFAULT now()",
        ),
    ),
)


def ddl(catalog: Catalog) -> list[str]:
    statements = [
        f"CREATE SCHEMA IF NOT EXISTS {catalog.mart}",
        f"CREATE SCHEMA IF NOT EXISTS {catalog.ops}",
    ]
    for table in MARTS:
        parts = [f"{name} {kind}" for name, kind in table.columns] + list(table.constraints)
        body = ",\n    ".join(parts).replace("{mart}", catalog.mart)
        statements.append(
            f"CREATE TABLE IF NOT EXISTS {catalog.mart}.{table.name} (\n    {body}\n)"
        )
    for name, parts in OPS_TABLES:
        body = ",\n    ".join(parts)
        statements.append(f"CREATE TABLE IF NOT EXISTS {catalog.ops}.{name} (\n    {body}\n)")
    return statements
