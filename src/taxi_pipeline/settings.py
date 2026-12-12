from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field

_BUCKET_NAME = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_JVM_MEMORY = re.compile(r"^[1-9][0-9]*[kmgt]$", re.IGNORECASE)


class SettingsError(ValueError):
    pass


@dataclass(frozen=True)
class S3Settings:
    endpoint_url: str
    access_key: str = field(repr=False)
    secret_key: str = field(repr=False)
    bucket: str

    def __post_init__(self) -> None:
        if not self.endpoint_url.startswith(("http://", "https://")):
            raise SettingsError(
                f"S3_ENDPOINT_URL must start with http:// or https://, got {self.endpoint_url!r}"
            )
        if not _BUCKET_NAME.fullmatch(self.bucket):
            raise SettingsError(f"LAKE_BUCKET is not a valid bucket name: {self.bucket!r}")


@dataclass(frozen=True)
class SparkSettings:
    master: str
    driver_memory: str

    def __post_init__(self) -> None:
        if not _JVM_MEMORY.fullmatch(self.driver_memory):
            raise SettingsError(
                f"SPARK_DRIVER_MEMORY must look like 1g or 512m, got {self.driver_memory!r}"
            )


@dataclass(frozen=True)
class Settings:
    s3: S3Settings
    spark: SparkSettings

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env

        def get(name: str, default: str) -> str:
            value = env.get(name, default).strip()
            if not value:
                raise SettingsError(f"{name} must not be empty")
            return value

        return cls(
            s3=S3Settings(
                endpoint_url=get("S3_ENDPOINT_URL", "http://minio:9000"),
                access_key=get("S3_ACCESS_KEY", "minioadmin"),
                secret_key=get("S3_SECRET_KEY", "minioadmin"),
                bucket=get("LAKE_BUCKET", "lake"),
            ),
            spark=SparkSettings(
                master=get("SPARK_MASTER", "local[*]"),
                driver_memory=get("SPARK_DRIVER_MEMORY", "1g"),
            ),
        )
