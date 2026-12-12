from __future__ import annotations

import json
import logging
import re
from collections.abc import Sequence
from datetime import UTC, date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from taxi_pipeline.ingest.bronze import read_manifest
from taxi_pipeline.silver.schema import RAW_SCHEMA
from taxi_pipeline.silver.transform import FLAG_COLUMNS, SilverFrames, to_silver
from taxi_pipeline.storage import ObjectStore

SILVER_PREFIX = "silver/taxi_trips"
REJECTED_PREFIX = "silver/taxi_trips_rejected"
QUALITY_PREFIX = "ops/quality/silver"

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


def partition_prefix(table_prefix: str, day: date) -> str:
    return f"{table_prefix}/trip_date={day.isoformat()}/"


def report_key(run_id: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9._-]", "_", run_id)
    return f"{QUALITY_PREFIX}/run_id={safe}/report.json"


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
        stale = [
            key for day in days for key in store.list_keys(partition_prefix(table_prefix, day))
        ]
        removed = store.delete_keys(stale)
        log.info("%s: removed %d object(s) from %d partition(s)", table_prefix, removed, len(days))

    for frame, table_prefix in ((frames.clean, SILVER_PREFIX), (frames.rejected, REJECTED_PREFIX)):
        (
            frame.repartition("trip_date")
            .write.mode("append")
            .partitionBy("trip_date")
            .parquet(f"{lake_root}/{table_prefix}")
        )


def _read_back(
    spark: SparkSession, lake_root: str, table_prefix: str, schema: StructType, days: Sequence[date]
) -> DataFrame:
    return (
        spark.read.schema(schema)
        .parquet(f"{lake_root}/{table_prefix}")
        .where(F.col("trip_date").isin(list(days)))
    )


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
    clean = _read_back(spark, lake_root, SILVER_PREFIX, frames.clean.schema, days)
    rejected = _read_back(spark, lake_root, REJECTED_PREFIX, frames.rejected.schema, days)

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
        "layer": "silver",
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
    store.put_bytes(
        report_key(run_id), json.dumps(report, indent=2).encode("utf-8"), "application/json"
    )
    log.info("silver %s: %s, totals %s", run_id, report["status"], report["totals"])

    unbalanced = [day for day in report["days"] if not day["balanced"]]
    if unbalanced:
        raise SilverReconciliationError(
            f"bronze rows != clean + rejected for {len(unbalanced)} day(s): {unbalanced[:5]}"
        )
    return report
