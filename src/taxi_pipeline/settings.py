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
class SodaSettings:
    base_url: str
    app_token: str = field(repr=False)
    page_size: int
    timeout_seconds: float
    count_timeout_seconds: float
    max_attempts: int

    def __post_init__(self) -> None:
        if not self.base_url.startswith(("http://", "https://")):
            raise SettingsError(
                f"SODA_BASE_URL must start with http:// or https://, got {self.base_url!r}"
            )
        if not 1 <= self.page_size <= 50_000:
            raise SettingsError(f"SODA_PAGE_SIZE must be between 1 and 50000, got {self.page_size}")
        if self.timeout_seconds <= 0 or self.count_timeout_seconds <= 0:
            raise SettingsError(
                "SODA_TIMEOUT_SECONDS and SODA_COUNT_TIMEOUT_SECONDS must be positive"
            )
        if self.max_attempts < 1:
            raise SettingsError(f"SODA_MAX_ATTEMPTS must be at least 1, got {self.max_attempts}")


@dataclass(frozen=True)
class AnalyticsDbSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str = field(repr=False)
    reader_user: str = "bi_reader"

    def __post_init__(self) -> None:
        if not 1 <= self.port <= 65535:
            raise SettingsError(f"ANALYTICS_DB_PORT must be between 1 and 65535, got {self.port}")


DEFAULT_MAX_REJECT_RATE = 0.01
DEFAULT_MAX_DAY_REJECT_RATE = 0.05
DEFAULT_FLAG_LIMITS = {
    "invalid_duration": 0.05,
    "invalid_distance": 0.20,
    "invalid_end": 0.05,
    "implausible_speed": 0.05,
    "amount_outlier": 0.001,
    "inconsistent_amount": 0.40,
    "unknown_pickup": 0.15,
}


@dataclass(frozen=True)
class QualitySettings:
    max_reject_rate: float = DEFAULT_MAX_REJECT_RATE
    max_day_reject_rate: float = DEFAULT_MAX_DAY_REJECT_RATE
    max_flag_rates: Mapping[str, float] = field(default_factory=lambda: dict(DEFAULT_FLAG_LIMITS))

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "max_flag_rates", {**DEFAULT_FLAG_LIMITS, **self.max_flag_rates}
        )
        limits = {
            "QUALITY_MAX_REJECT_RATE": self.max_reject_rate,
            "QUALITY_MAX_DAY_REJECT_RATE": self.max_day_reject_rate,
            **{quality_env_name(name): value for name, value in self.max_flag_rates.items()},
        }
        for name, value in limits.items():
            if not 0 <= value <= 1:
                raise SettingsError(f"{name} must be between 0 and 1, got {value}")
        unknown = set(self.max_flag_rates) - set(DEFAULT_FLAG_LIMITS)
        if unknown:
            raise SettingsError(f"unknown quality flag limits: {sorted(unknown)}")


def quality_env_name(check: str) -> str:
    return f"QUALITY_MAX_{check.upper()}_RATE"


@dataclass(frozen=True)
class Settings:
    s3: S3Settings
    spark: SparkSettings
    soda: SodaSettings
    analytics_db: AnalyticsDbSettings
    quality: QualitySettings = field(default_factory=QualitySettings)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env

        def get(name: str, default: str) -> str:
            value = env.get(name, default).strip()
            if not value:
                raise SettingsError(f"{name} must not be empty")
            return value

        def get_number(name: str, default: str, kind: type[int] | type[float]) -> int | float:
            raw = get(name, default)
            try:
                return kind(raw)
            except ValueError as exc:
                raise SettingsError(f"{name} must be a {kind.__name__}, got {raw!r}") from exc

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
            soda=SodaSettings(
                base_url=get("SODA_BASE_URL", "https://data.cityofchicago.org/resource/wrvz-psew"),
                app_token=env.get("SODA_APP_TOKEN", "").strip(),
                page_size=get_number("SODA_PAGE_SIZE", "50000", int),
                timeout_seconds=get_number("SODA_TIMEOUT_SECONDS", "120", float),
                count_timeout_seconds=get_number("SODA_COUNT_TIMEOUT_SECONDS", "60", float),
                max_attempts=get_number("SODA_MAX_ATTEMPTS", "5", int),
            ),
            analytics_db=AnalyticsDbSettings(
                host=get("ANALYTICS_DB_HOST", "postgres"),
                port=get_number("ANALYTICS_DB_PORT", "5432", int),
                dbname=get("ANALYTICS_DB_NAME", "analytics"),
                user=get("ANALYTICS_DB_USER", "analytics"),
                password=get("ANALYTICS_DB_PASSWORD", "analytics"),
                reader_user=get("BI_DB_USER", "bi_reader"),
            ),
            quality=QualitySettings(
                max_reject_rate=get_number(
                    "QUALITY_MAX_REJECT_RATE", str(DEFAULT_MAX_REJECT_RATE), float
                ),
                max_day_reject_rate=get_number(
                    "QUALITY_MAX_DAY_REJECT_RATE", str(DEFAULT_MAX_DAY_REJECT_RATE), float
                ),
                max_flag_rates={
                    name: get_number(quality_env_name(name), str(default), float)
                    for name, default in DEFAULT_FLAG_LIMITS.items()
                },
            ),
        )
