from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import UTC, date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from taxi_pipeline import lake
from taxi_pipeline.ingest.bronze import read_manifest
from taxi_pipeline.silver.schema import BRONZE_SCHEMA, RAW_SCHEMA
from taxi_pipeline.silver.transform import FLAG_COLUMNS, SilverFrames, to_silver
from taxi_pipeline.storage import ObjectStore

SILVER_PREFIX = "silver/taxi_trips"
REJECTED_PREFIX = "silver/taxi_trips_rejected"
LAYER = "silver"

CSV_OPTIONS = {
    "header": "true",
    "enforceSchema": "false",
    "mode": "FAILFAST",
    "multiLine": "true",
    "escape": '"',
}

log = logging.getLogger(__name__)


class MissingBronzeError(RuntimeError):
    pass


class SilverReconciliationError(RuntimeError):
    pass


def clean_schema(spark: SparkSession) -> StructType:
    return to_silver(spark.createDataFrame([], BRONZE_SCHEMA)).clean.schema


def report_key(run_id: str) -> str:
    return lake.report_key(LAYER, run_id)


def load_bronze(
    spark: SparkSession, store: ObjectStore, lake_root: str, days: Sequence[date]
) -> tuple[DataFrame, dict[str, int]]:
    expected: dict[str, int] = {}
    paths: list[str] = []
    for day in days:
        manifest = read_manifest(store, day)
        if manifest is None:
            raise MissingBronzeError(f"no bronze manifest for {day.isoformat()}; ingest it first")
        expected[day.isoformat()] = manifest["rows"]
        paths += [f"{lake_root}/{page['key']}" for page in manifest["pages"]]

    source = F.input_file_name()
    raw = (
        spark.read.schema(RAW_SCHEMA)
        .options(**CSV_OPTIONS)
        .csv(paths)
        .withColumn("source_file", source)
        .withColumn(
            "trip_date", F.to_date(F.regexp_extract(source, r"trip_date=(\d{4}-\d{2}-\d{2})/", 1))
        )
        .withColumn("bronze_attempt_id", F.regexp_extract(source, r"attempt=([^/]+)/", 1))
    )
    return raw, expected


def write_silver(
    frames: SilverFrames, store: ObjectStore, lake_root: str, days: Sequence[date]
) -> None:
    for table_prefix in (SILVER_PREFIX, REJECTED_PREFIX):
        lake.clear_partitions(store, table_prefix, days)
    lake.append_partitions(frames.clean, lake_root, SILVER_PREFIX)
    lake.append_partitions(frames.rejected, lake_root, REJECTED_PREFIX)


def _counts_by_day(frame: DataFrame) -> dict[str, int]:
    return {
        row["trip_date"].isoformat(): row["count"]
        for row in frame.groupBy("trip_date").count().collect()
    }


def build_report(
    spark: SparkSession,
    lake_root: str,
    frames: SilverFrames,
    days: Sequence[date],
    expected: dict[str, int],
    run_id: str,
) -> dict:
    clean = lake.read_partitions(spark, lake_root, SILVER_PREFIX, frames.clean.schema, days)
    rejected = lake.read_partitions(spark, lake_root, REJECTED_PREFIX, frames.rejected.schema, days)

    clean_by_day = _counts_by_day(clean)
    rejected_by_day = _counts_by_day(rejected)
    per_day = []
    for day in days:
        key = day.isoformat()
        bronze, kept, dropped = expected[key], clean_by_day.get(key, 0), rejected_by_day.get(key, 0)
        per_day.append(
            {
                "trip_date": key,
                "bronze": bronze,
                "clean": kept,
                "rejected": dropped,
                "balanced": bronze == kept + dropped,
            }
        )

    reasons = {
        row["reason"]: row["count"]
        for row in rejected.select(F.explode("reject_reasons").alias("reason"))
        .groupBy("reason")
        .count()
        .collect()
    }
    flag_row = clean.agg(
        *[F.count(F.when(F.col(name), 1)).alias(f"{name}:true") for name in FLAG_COLUMNS],
        *[F.count(F.when(~F.col(name), 1)).alias(f"{name}:false") for name in FLAG_COLUMNS],
    ).first()
    flags = {
        name: {"true": flag_row[f"{name}:true"], "false": flag_row[f"{name}:false"]}
        for name in FLAG_COLUMNS
    }

    totals = {
        field: sum(day[field] for day in per_day) for field in ("bronze", "clean", "rejected")
    }
    return {
        "layer": LAYER,
        "run_id": run_id,
        "generated_at": datetime.now(UTC).isoformat(),
        "status": "ok" if all(day["balanced"] for day in per_day) else "unbalanced",
        "totals": totals,
        "days": per_day,
        "reject_reasons": dict(sorted(reasons.items())),
        "flags": flags,
    }


def run_silver(
    spark: SparkSession,
    store: ObjectStore,
    lake_root: str,
    days: Sequence[date],
    run_id: str,
) -> dict:
    raw, expected = load_bronze(spark, store, lake_root, days)
    frames = to_silver(raw)
    write_silver(frames, store, lake_root, days)

    report = build_report(spark, lake_root, frames, days, expected, run_id)
    lake.write_report(store, LAYER, run_id, report)
    log.info("silver %s: %s, totals %s", run_id, report["status"], report["totals"])

    unbalanced = [day for day in report["days"] if not day["balanced"]]
    if unbalanced:
        raise SilverReconciliationError(
            f"bronze rows != clean + rejected for {len(unbalanced)} day(s): {unbalanced[:5]}"
        )
    return report
