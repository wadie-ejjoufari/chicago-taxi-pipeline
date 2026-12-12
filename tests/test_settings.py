import dataclasses

import pytest

from taxi_pipeline.settings import Settings, SettingsError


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
