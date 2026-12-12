from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import UTC, date, datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_pipeline import lake
from taxi_pipeline.gold.marts import (
    MONEY_SUM,
    agg_daily,
    agg_hourly,
    agg_payment_daily,
    agg_zone_daily,
)
from taxi_pipeline.gold.zones import zone_frame
from taxi_pipeline.silver.job import SILVER_PREFIX, clean_schema
from taxi_pipeline.storage import ObjectStore

LAYER = "gold"
GOLD_PREFIX = "gold"
DIM_ZONE = "dim_zone"

MART_KEYS: dict[str, tuple[str, ...]] = {
    "agg_daily": ("trip_date",),
    "agg_zone_daily": ("trip_date", "pickup_community_area"),
    "agg_hourly": ("trip_date", "pickup_hour"),
    "agg_payment_daily": ("trip_date", "payment_type"),
}

log = logging.getLogger(__name__)


class GoldReconciliationError(RuntimeError):
    pass


def table_prefix(name: str) -> str:
    return f"{GOLD_PREFIX}/{name}"


def report_key(run_id: str) -> str:
    return lake.report_key(LAYER, run_id)


def build_marts(silver: DataFrame, zones: DataFrame) -> dict[str, DataFrame]:
    return {
        "agg_daily": agg_daily(silver),
        "agg_zone_daily": agg_zone_daily(silver, zones),
        "agg_hourly": agg_hourly(silver),
        "agg_payment_daily": agg_payment_daily(silver),
    }


def _day_totals(frame: DataFrame, trips: Column, revenue: Column) -> dict[str, tuple]:
    rows = frame.groupBy("trip_date").agg(
        trips.alias("trips"), F.coalesce(revenue, F.lit(0)).cast(MONEY_SUM).alias("revenue")
    )
    return {row["trip_date"].isoformat(): (row["trips"], row["revenue"]) for row in rows.collect()}


def check_marts(
    spark: SparkSession,
    lake_root: str,
    silver: DataFrame,
    marts: dict[str, DataFrame],
    days: Sequence[date],
) -> tuple[dict, list[dict]]:
    expected = _day_totals(silver, F.count(F.lit(1)), F.sum("trip_total"))
    checks = []
    for name, keys in MART_KEYS.items():
        written = lake.read_partitions(
            spark, lake_root, table_prefix(name), marts[name].schema, days
        )
        actual = _day_totals(written, F.sum("trips"), F.sum("revenue_usd"))
        mismatched = sorted(
            day for day in expected.keys() | actual.keys() if expected.get(day) != actual.get(day)
        )
        duplicate_keys = written.groupBy(*keys).count().where(F.col("count") > 1).count()
        checks.append(
            {
                "table": name,
                "rows": written.count(),
                "mismatched_days": mismatched,
                "duplicate_keys": duplicate_keys,
                "passed": not mismatched and duplicate_keys == 0,
            }
        )
    silver_totals = {
        "trips": sum(trips for trips, _ in expected.values()),
        "revenue_usd": str(sum(revenue for _, revenue in expected.values())),
        "days_with_trips": len(expected),
        "days_without_trips": sorted(
            day.isoformat() for day in days if day.isoformat() not in expected
        ),
    }
    return silver_totals, checks


def run_gold(
    spark: SparkSession,
    store: ObjectStore,
    lake_root: str,
    days: Sequence[date],
    run_id: str,
) -> dict:
    silver = lake.read_partitions(spark, lake_root, SILVER_PREFIX, clean_schema(spark), days)
    zones = zone_frame(spark)
    zones.coalesce(1).write.mode("overwrite").parquet(f"{lake_root}/{table_prefix(DIM_ZONE)}")

    marts = build_marts(silver, zones)
    for name, frame in marts.items():
        lake.replace_partitions(frame, store, lake_root, table_prefix(name), days)

    silver_totals, checks = check_marts(spark, lake_root, silver, marts, days)
    failed = [check for check in checks if not check["passed"]]
    report = {
        "layer": LAYER,
        "run_id": run_id,
        "generated_at": datetime.now(UTC).isoformat(),
        "status": "failed" if failed else "ok",
        "silver": silver_totals,
        "tables": checks,
    }
    lake.write_report(store, LAYER, run_id, report)
    log.info("gold %s: %s, silver %s", run_id, report["status"], silver_totals)

    if failed:
        raise GoldReconciliationError(
            "gold does not reconcile with silver: "
            + "; ".join(
                f"{check['table']} days={check['mismatched_days'][:5]} "
                f"duplicate_keys={check['duplicate_keys']}"
                for check in failed
            )
        )
    return report
