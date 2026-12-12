from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
)

from taxi_pipeline.ingest.soda import SODA_COLUMNS

RAW_SCHEMA = StructType([StructField(name, StringType(), True) for name in SODA_COLUMNS])

BRONZE_SCHEMA = StructType(
    RAW_SCHEMA.fields
    + [
        StructField("trip_date", DateType(), True),
        StructField("bronze_attempt_id", StringType(), True),
        StructField("source_file", StringType(), True),
    ]
)

SODA_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS"
INTEGER_PATTERN = r"^-?[0-9]+$"
MONEY_PATTERN = r"^-?[0-9]+(\.[0-9]{1,2})?$"

MONEY = DecimalType(10, 2)

TYPED_COLUMNS: dict[str, DataType] = {
    "trip_id": StringType(),
    "taxi_id": StringType(),
    "trip_start_timestamp": TimestampNTZType(),
    "trip_end_timestamp": TimestampNTZType(),
    "trip_seconds": IntegerType(),
    "trip_miles": DoubleType(),
    "pickup_census_tract": StringType(),
    "dropoff_census_tract": StringType(),
    "pickup_community_area": IntegerType(),
    "dropoff_community_area": IntegerType(),
    "fare": MONEY,
    "tips": MONEY,
    "tolls": MONEY,
    "extras": MONEY,
    "trip_total": MONEY,
    "payment_type": StringType(),
    "company": StringType(),
    "pickup_centroid_latitude": DoubleType(),
    "pickup_centroid_longitude": DoubleType(),
    "dropoff_centroid_latitude": DoubleType(),
    "dropoff_centroid_longitude": DoubleType(),
}

DROPPED_COLUMNS = ("pickup_centroid_location", "dropoff_centroid_location")

MONEY_COLUMNS = ("fare", "tips", "tolls", "extras", "trip_total")

PARSED_COLUMNS = tuple(
    name for name, dtype in TYPED_COLUMNS.items() if not isinstance(dtype, StringType)
)

assert set(TYPED_COLUMNS) | set(DROPPED_COLUMNS) == set(SODA_COLUMNS)


def raw_value(name: str) -> Column:
    return F.nullif(F.trim(F.col(name)), F.lit(""))


def typed_value(name: str) -> Column:
    dtype = TYPED_COLUMNS[name]
    raw = raw_value(name)
    if isinstance(dtype, TimestampNTZType):
        return F.to_timestamp_ntz(raw, F.lit(SODA_TIMESTAMP_FORMAT))
    if isinstance(dtype, StringType):
        return raw
    if isinstance(dtype, IntegerType):
        return F.when(raw.rlike(INTEGER_PATTERN), raw.cast(dtype))
    if isinstance(dtype, DecimalType):
        return F.when(raw.rlike(MONEY_PATTERN), raw.cast(dtype))
    return raw.cast(dtype)
