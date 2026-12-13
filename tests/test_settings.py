import dataclasses
from pathlib import Path

import pytest
import yaml

from taxi_pipeline.settings import QualitySettings, Settings, SettingsError, quality_env_name


def test_defaults_match_compose_defaults():
    settings = Settings.from_env({})

    assert settings.s3.endpoint_url == "http://minio:9000"
    assert settings.s3.access_key == "minioadmin"
    assert settings.s3.secret_key == "minioadmin"
    assert settings.s3.bucket == "lake"
    assert settings.spark.master == "local[*]"
    assert settings.spark.driver_memory == "1g"


def test_environment_overrides_defaults():
    settings = Settings.from_env(
        {
            "S3_ENDPOINT_URL": "https://s3.example.com",
            "LAKE_BUCKET": "my-lake",
            "SPARK_MASTER": "local[2]",
            "SPARK_DRIVER_MEMORY": "2G",
        }
    )

    assert settings.s3.endpoint_url == "https://s3.example.com"
    assert settings.s3.bucket == "my-lake"
    assert settings.spark.master == "local[2]"
    assert settings.spark.driver_memory == "2G"


def test_values_are_stripped():
    assert Settings.from_env({"LAKE_BUCKET": "  lake  "}).s3.bucket == "lake"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("S3_ENDPOINT_URL", "minio:9000"),
        ("LAKE_BUCKET", "Bad_Bucket"),
        ("LAKE_BUCKET", "ab"),
        ("SPARK_DRIVER_MEMORY", "lots"),
        ("SPARK_DRIVER_MEMORY", "0g"),
        ("S3_ACCESS_KEY", ""),
        ("S3_SECRET_KEY", "   "),
    ],
)
def test_invalid_values_are_rejected(name, value):
    with pytest.raises(SettingsError, match=name):
        Settings.from_env({name: value})


def test_secrets_are_hidden_from_repr():
    settings = Settings.from_env({"S3_ACCESS_KEY": "key-123", "S3_SECRET_KEY": "secret-456"})

    assert "key-123" not in repr(settings)
    assert "secret-456" not in repr(settings)


def test_settings_are_immutable():
    settings = Settings.from_env({})

    with pytest.raises(dataclasses.FrozenInstanceError):
        settings.s3.bucket = "other"


def test_soda_defaults():
    soda = Settings.from_env({}).soda

    assert soda.base_url == "https://data.cityofchicago.org/resource/wrvz-psew"
    assert soda.app_token == ""
    assert soda.page_size == 50_000
    assert soda.timeout_seconds == 120
    assert soda.count_timeout_seconds == 60
    assert soda.max_attempts == 5


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("SODA_BASE_URL", "data.cityofchicago.org"),
        ("SODA_PAGE_SIZE", "0"),
        ("SODA_PAGE_SIZE", "60000"),
        ("SODA_PAGE_SIZE", "lots"),
        ("SODA_TIMEOUT_SECONDS", "-1"),
        ("SODA_COUNT_TIMEOUT_SECONDS", "0"),
        ("SODA_MAX_ATTEMPTS", "0"),
    ],
)
def test_invalid_soda_values_are_rejected(name, value):
    with pytest.raises(SettingsError, match=name):
        Settings.from_env({name: value})


def test_soda_app_token_is_optional_and_hidden():
    settings = Settings.from_env({"SODA_APP_TOKEN": "token-789"})

    assert settings.soda.app_token == "token-789"
    assert "token-789" not in repr(settings)


def test_analytics_db_defaults_match_compose_defaults():
    db = Settings.from_env({}).analytics_db

    assert (db.host, db.port, db.dbname, db.user, db.password, db.reader_user) == (
        "postgres",
        5432,
        "analytics",
        "analytics",
        "analytics",
        "bi_reader",
    )


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("ANALYTICS_DB_PORT", "0"),
        ("ANALYTICS_DB_PORT", "70000"),
        ("ANALYTICS_DB_PORT", "pg"),
        ("ANALYTICS_DB_HOST", ""),
        ("ANALYTICS_DB_PASSWORD", " "),
        ("BI_DB_USER", ""),
    ],
)
def test_invalid_analytics_db_values_are_rejected(name, value):
    with pytest.raises(SettingsError, match=name):
        Settings.from_env({name: value})


def test_analytics_db_password_is_hidden():
    settings = Settings.from_env({"ANALYTICS_DB_PASSWORD": "pg-secret-789"})

    assert "pg-secret-789" not in repr(settings)


def test_quality_defaults():
    quality = Settings.from_env({}).quality

    assert quality.max_reject_rate == 0.01
    assert quality.max_day_reject_rate == 0.05
    assert quality.max_flag_rates["invalid_distance"] == 0.20
    assert quality.max_flag_rates["amount_outlier"] == 0.001


def test_quality_limits_come_from_the_environment():
    quality = Settings.from_env(
        {"QUALITY_MAX_REJECT_RATE": "0.02", "QUALITY_MAX_UNKNOWN_PICKUP_RATE": "0.3"}
    ).quality

    assert quality.max_reject_rate == 0.02
    assert quality.max_flag_rates["unknown_pickup"] == 0.3
    assert quality.max_flag_rates["invalid_distance"] == 0.20


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("QUALITY_MAX_REJECT_RATE", "1.5"),
        ("QUALITY_MAX_DAY_REJECT_RATE", "-0.1"),
        ("QUALITY_MAX_INVALID_DISTANCE_RATE", "nan"),
        ("QUALITY_MAX_UNKNOWN_PICKUP_RATE", "a lot"),
    ],
)
def test_invalid_quality_limits_are_rejected(name, value):
    with pytest.raises(SettingsError, match=name):
        Settings.from_env({name: value})


def test_unknown_quality_flag_limits_are_rejected():
    with pytest.raises(SettingsError, match="unknown quality flag"):
        QualitySettings(max_flag_rates={"invalid_colour": 0.1})


class RecordingEnv(dict):
    def __init__(self):
        super().__init__()
        self.names = set()

    def get(self, name, default=None):
        self.names.add(name)
        return super().get(name, default)


def test_compose_passes_every_setting_to_the_airflow_containers():
    compose_file = Path(__file__).resolve().parents[1] / "docker-compose.yml"
    env = yaml.safe_load(compose_file.read_text())["x-airflow-common"]["environment"]
    recorder = RecordingEnv()

    Settings.from_env(recorder)

    assert recorder.names
    assert recorder.names - set(env) == set()


def test_compose_passes_every_quality_limit_with_the_same_default():
    compose_file = Path(__file__).resolve().parents[1] / "docker-compose.yml"
    compose = yaml.safe_load(compose_file.read_text())
    env = compose["x-airflow-common"]["environment"]
    quality = Settings.from_env({}).quality
    expected = {
        "QUALITY_MAX_REJECT_RATE": quality.max_reject_rate,
        "QUALITY_MAX_DAY_REJECT_RATE": quality.max_day_reject_rate,
        **{quality_env_name(name): value for name, value in quality.max_flag_rates.items()},
    }

    defaults = {
        name: float(value.split(":-", 1)[1].rstrip("}"))
        for name, value in env.items()
        if name.startswith("QUALITY_")
    }
    assert defaults == expected
