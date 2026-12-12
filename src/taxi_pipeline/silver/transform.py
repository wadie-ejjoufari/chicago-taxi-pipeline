from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from taxi_pipeline.ingest.soda import SODA_COLUMNS
from taxi_pipeline.silver.schema import (
    MONEY_COLUMNS,
    PARSED_COLUMNS,
    TYPED_COLUMNS,
    raw_value,
    typed_value,
)

MAX_TRIP_SECONDS = 6 * 3600
MAX_TRIP_MILES = 100.0
MAX_SPEED_MPH = 80.0
AMOUNT_OUTLIER_USD = 1000
AMOUNT_TOLERANCE_USD = 0.01
CHICAGO_COMMUNITY_AREAS = (1, 77)

LINEAGE_COLUMNS = ("trip_date", "bronze_attempt_id", "source_file")

FLAG_COLUMNS = (
    "is_duration_valid",
    "is_distance_valid",
    "is_end_valid",
    "is_speed_plausible",
    "is_amount_outlier",
    "is_amount_consistent",
    "is_pickup_area_known",
)

DUPLICATE_REASON = "duplicate_trip_id"


@dataclass(frozen=True)
class SilverFrames:
    clean: DataFrame
    rejected: DataFrame


def _reasons() -> Column:
    checks = [
        (F.col("trip_id").isNull(), "missing_trip_id"),
        (F.col("_raw_trip_start_timestamp").isNull(), "missing_trip_start_timestamp"),
    ]
    checks += [
        (F.col(f"_raw_{name}").isNotNull() & F.col(name).isNull(), f"invalid_{name}")
        for name in PARSED_COLUMNS
    ]
    checks.append(
        (F.to_date("trip_start_timestamp") != F.col("trip_date"), "start_outside_trip_date")
    )
    checks += [(F.col(name) < 0, f"negative_{name}") for name in MONEY_COLUMNS]
    flagged = F.array(*[F.when(condition, F.lit(reason)) for condition, reason in checks])
    return F.filter(flagged, lambda reason: reason.isNotNull())


def _flags() -> list[Column]:
    seconds, miles = F.col("trip_seconds"), F.col("trip_miles")
    duration_ok = seconds.isNotNull() & (seconds > 0) & (seconds <= MAX_TRIP_SECONDS)
    distance_ok = miles.isNotNull() & (miles > 0) & (miles <= MAX_TRIP_MILES)
    speed = miles / (seconds / F.lit(3600.0))
    components = sum(F.coalesce(F.col(name), F.lit(0)) for name in MONEY_COLUMNS[:-1])
    gap = F.col("trip_total") - components
    area = F.col("pickup_community_area")
    low, high = CHICAGO_COMMUNITY_AREAS
    return [
        duration_ok.alias("is_duration_valid"),
        distance_ok.alias("is_distance_valid"),
        F.coalesce(
            F.col("trip_end_timestamp") >= F.col("trip_start_timestamp"), F.lit(False)
        ).alias("is_end_valid"),
        F.when(duration_ok & distance_ok, speed <= MAX_SPEED_MPH).alias("is_speed_plausible"),
        F.coalesce(
            (F.col("fare") >= AMOUNT_OUTLIER_USD) | (F.col("trip_total") >= AMOUNT_OUTLIER_USD),
            F.lit(False),
        ).alias("is_amount_outlier"),
        gap.alias("amount_gap"),
        F.coalesce(F.abs(gap) <= AMOUNT_TOLERANCE_USD, F.lit(False)).alias("is_amount_consistent"),
        F.coalesce(area.between(low, high), F.lit(False)).alias("is_pickup_area_known"),
    ]


def to_silver(raw: DataFrame) -> SilverFrames:
    typed = raw.select(
        *[typed_value(name).alias(name) for name in TYPED_COLUMNS],
        *[raw_value(name).alias(f"_raw_{name}") for name in PARSED_COLUMNS],
        F.struct(*[F.col(name) for name in SODA_COLUMNS]).alias("raw"),
        F.sha2(F.to_json(F.struct(*[F.col(name) for name in SODA_COLUMNS])), 256).alias("_hash"),
        *LINEAGE_COLUMNS,
    ).withColumn("reject_reasons", _reasons())

    valid = typed.filter(F.size("reject_reasons") == 0)
    first_wins = Window.partitionBy("trip_id").orderBy("bronze_attempt_id", "source_file", "_hash")
    ranked = valid.withColumn("_rank", F.row_number().over(first_wins))

    clean = ranked.filter(F.col("_rank") == 1).select(*TYPED_COLUMNS, *_flags(), *LINEAGE_COLUMNS)

    duplicates = ranked.filter(F.col("_rank") > 1).withColumn(
        "reject_reasons", F.array(F.lit(DUPLICATE_REASON))
    )
    rejected = (
        typed.filter(F.size("reject_reasons") > 0)
        .unionByName(duplicates.drop("_rank"))
        .select("trip_id", "reject_reasons", "raw", *LINEAGE_COLUMNS)
    )
    return SilverFrames(clean=clean, rejected=rejected)
