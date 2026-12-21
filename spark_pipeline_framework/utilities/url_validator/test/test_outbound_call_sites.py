"""Each call site Aikido flags as SSRF must refuse a cloud-metadata URL."""

from typing import Callable

import pytest
from pyspark.sql import SparkSession

from spark_pipeline_framework.transformers.http_data_receiver.v1.http_data_receiver import (
    HttpDataReceiver,
)
from spark_pipeline_framework.utilities.fhir_helpers.token_helper import TokenHelper
from spark_pipeline_framework.utilities.file_downloader.file_downloader import (
    FileDownloader,
)
from spark_pipeline_framework.utilities.url_validator.outbound_url_validator import (
    UnsafeUrlError,
)

_METADATA_URL = "http://169.254.169.254/latest/meta-data/"


def _token_helper_get_oauth_token() -> None:
    TokenHelper.get_oauth_token(
        token_url=_METADATA_URL, client_id="id", client_secret="secret", scope=None
    )


def _file_downloader_to_s3() -> None:
    FileDownloader(
        url=_METADATA_URL, download_path="s3://bucket/path"
    ).download_files_to_s3(filename="f.csv", bucket="bucket", download_path="path")


def _file_downloader_locally() -> None:
    FileDownloader(
        url=_METADATA_URL, download_path="file:///tmp"
    ).download_files_locally(filename="f.csv")


@pytest.mark.parametrize(
    "call_site",
    [
        _token_helper_get_oauth_token,
        _file_downloader_to_s3,
        _file_downloader_locally,
    ],
    ids=["token_helper", "file_downloader_s3", "file_downloader_local"],
)
def test_call_site_refuses_metadata_url(call_site: Callable[[], None]) -> None:
    with pytest.raises(UnsafeUrlError):
        call_site()


def test_well_known_lookup_refuses_metadata_url() -> None:
    # TokenHelper logs and returns None on any discovery failure.
    assert (
        TokenHelper.get_auth_server_url_from_well_known_url(
            well_known_url=_METADATA_URL
        )
        is None
    )


def test_http_data_receiver_v1_refuses_metadata_url(
    spark_session: SparkSession,
) -> None:
    transformer = HttpDataReceiver(url=_METADATA_URL, view="metadata_view")

    with pytest.raises(UnsafeUrlError):
        transformer.transform(spark_session.range(1))
