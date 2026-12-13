import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from taxi_pipeline.settings import S3Settings
from taxi_pipeline.storage import S3Store


@pytest.fixture
def stubbed():
    client = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="key",
        aws_secret_access_key="secret",
    )
    settings = S3Settings(
        endpoint_url="http://minio:9000", access_key="key", secret_key="secret", bucket="lake"
    )
    with Stubber(client) as stubber:
        yield S3Store(settings, client=client), stubber
        stubber.assert_no_pending_responses()


def test_ensure_bucket_creates_the_bucket(stubbed):
    store, stubber = stubbed
    stubber.add_response("create_bucket", {}, {"Bucket": "lake"})
    store.ensure_bucket()


def test_ensure_bucket_accepts_an_existing_bucket(stubbed):
    store, stubber = stubbed
    stubber.add_client_error("create_bucket", service_error_code="BucketAlreadyOwnedByYou")
    store.ensure_bucket()


def test_ensure_bucket_raises_on_other_errors(stubbed):
    store, stubber = stubbed
    stubber.add_client_error("create_bucket", service_error_code="AccessDenied")
    with pytest.raises(ClientError):
        store.ensure_bucket()
