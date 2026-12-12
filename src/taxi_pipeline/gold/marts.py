from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from taxi_pipeline.silver.schema import MONEY

MONEY_SUM = DecimalType(18, 2)


def _count_if(condition: Column) -> Column:
    return F.count(F.when(condition, 1))


def _money_sum(value: Column) -> Column:
    return F.coalesce(F.sum(value), F.lit(0)).cast(MONEY_SUM)


def trip_metrics() -> list[Column]:
    total = F.col("trip_total")
    duration_ok, distance_ok = F.col("is_duration_valid"), F.col("is_distance_valid")
    return [
        F.count(F.lit(1)).alias("trips"),
        _money_sum(total).alias("revenue_usd"),
        _money_sum(F.when(~F.col("is_amount_outlier"), total)).alias("revenue_excl_outliers_usd"),
        _money_sum(F.col("fare")).alias("fare_usd"),
        _money_sum(F.col("tips")).alias("tips_usd"),
        _money_sum(F.col("tolls")).alias("tolls_usd"),
        _money_sum(F.col("extras")).alias("extras_usd"),
        F.round(F.avg(total), 2).cast(MONEY).alias("avg_revenue_per_trip_usd"),
        _count_if(total.isNull()).alias("trips_missing_total"),
        _count_if(duration_ok).alias("duration_trips"),
        (F.avg(F.when(duration_ok, F.col("trip_seconds"))) / 60).alias("avg_trip_minutes"),
        _count_if(distance_ok).alias("distance_trips"),
        F.avg(F.when(distance_ok, F.col("trip_miles"))).alias("avg_trip_miles"),
        _count_if(F.col("is_amount_outlier")).alias("amount_outlier_trips"),
        _count_if(~F.col("is_pickup_area_known")).alias("unknown_pickup_trips"),
    ]


def aggregate(silver: DataFrame, keys: Sequence[str]) -> DataFrame:
    return silver.groupBy(*keys).agg(*trip_metrics())


def agg_daily(silver: DataFrame) -> DataFrame:
    return aggregate(silver, ["trip_date"])
