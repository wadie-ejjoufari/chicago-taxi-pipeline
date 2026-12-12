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
