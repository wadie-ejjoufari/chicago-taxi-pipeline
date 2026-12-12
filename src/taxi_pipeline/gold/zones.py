from __future__ import annotations

import csv
import io
from dataclasses import dataclass
from importlib.resources import files

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from taxi_pipeline.silver.transform import CHICAGO_COMMUNITY_AREAS

SEED_FILE = "community_areas.csv"

ZONE_SCHEMA = StructType(
    [
        StructField("community_area", IntegerType(), False),
        StructField("name", StringType(), False),
        StructField("official_name", StringType(), False),
    ]
)


@dataclass(frozen=True)
class Zone:
    community_area: int
    name: str
    official_name: str


def load_zones() -> list[Zone]:
    text = files(__package__).joinpath(SEED_FILE).read_text(encoding="utf-8")
    zones = [
        Zone(int(row["community_area"]), row["name"], row["official_name"])
        for row in csv.DictReader(io.StringIO(text))
    ]
    low, high = CHICAGO_COMMUNITY_AREAS
    if [zone.community_area for zone in zones] != list(range(low, high + 1)):
        raise ValueError(f"{SEED_FILE} must list community areas {low}..{high} in order")
    if len({zone.name for zone in zones}) != len(zones):
        raise ValueError(f"{SEED_FILE} has duplicate zone names")
    return zones


def zone_frame(spark: SparkSession) -> DataFrame:
    rows = [(zone.community_area, zone.name, zone.official_name) for zone in load_zones()]
    return spark.createDataFrame(rows, ZONE_SCHEMA)
