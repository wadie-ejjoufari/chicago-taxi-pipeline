from __future__ import annotations

import json
import logging
import re
from collections.abc import Sequence
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from taxi_pipeline.storage import ObjectStore

QUALITY_PREFIX = "ops/quality"

log = logging.getLogger(__name__)


def partition_prefix(table_prefix: str, day: date) -> str:
    return f"{table_prefix}/trip_date={day.isoformat()}/"


def report_key(layer: str, run_id: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9._-]", "_", run_id)
    return f"{QUALITY_PREFIX}/{layer}/run_id={safe}/report.json"


def write_report(store: ObjectStore, layer: str, run_id: str, report: dict) -> str:
    key = report_key(layer, run_id)
    store.put_bytes(key, json.dumps(report, indent=2).encode("utf-8"), "application/json")
    return key


def clear_partitions(store: ObjectStore, table_prefix: str, days: Sequence[date]) -> int:
    stale = [key for day in days for key in store.list_keys(partition_prefix(table_prefix, day))]
    removed = store.delete_keys(stale)
    log.info("%s: removed %d object(s) from %d partition(s)", table_prefix, removed, len(days))
    return removed


def append_partitions(frame: DataFrame, lake_root: str, table_prefix: str) -> None:
    (
        frame.repartition("trip_date")
        .write.mode("append")
        .partitionBy("trip_date")
        .parquet(f"{lake_root}/{table_prefix}")
    )


def replace_partitions(
    frame: DataFrame,
    store: ObjectStore,
    lake_root: str,
    table_prefix: str,
    days: Sequence[date],
) -> None:
    clear_partitions(store, table_prefix, days)
    append_partitions(frame, lake_root, table_prefix)


def read_partitions(
    spark: SparkSession,
    lake_root: str,
    table_prefix: str,
    schema: StructType,
    days: Sequence[date],
) -> DataFrame:
    return (
        spark.read.schema(schema)
        .parquet(f"{lake_root}/{table_prefix}")
        .where(F.col("trip_date").isin(list(days)))
    )
