from __future__ import annotations

from collections.abc import Iterable
from datetime import date

from pyspark.sql import DataFrame, SparkSession

from taxi_pipeline.ingest.soda import SODA_COLUMNS
from taxi_pipeline.silver.schema import BRONZE_SCHEMA
from taxi_pipeline.silver.transform import to_silver

DAY = date(2023, 1, 2)


def raw_frame(
    spark: SparkSession,
    rows: Iterable[dict],
    *,
    attempt: str = "a1",
    source: str = "page-00000.csv",
) -> DataFrame:
    records = []
    for row in rows:
        row = dict(row)
        lineage = (row.pop("_date", DAY), row.pop("_attempt", attempt), row.pop("_source", source))
        records.append(tuple(row[name] for name in SODA_COLUMNS) + lineage)
    return spark.createDataFrame(records, BRONZE_SCHEMA)


def silver_frame(spark: SparkSession, rows: Iterable[dict]) -> DataFrame:
    return to_silver(raw_frame(spark, rows)).clean
