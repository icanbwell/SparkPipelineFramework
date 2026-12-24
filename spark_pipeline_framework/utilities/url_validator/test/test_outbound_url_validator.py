import socket
from typing import Any, List, Tuple

import pytest

from spark_pipeline_framework.utilities.url_validator.outbound_url_validator import (
    UnsafeUrlError,
    validate_outbound_url,
)


@pytest.mark.parametrize(
    "url",
    [
        "http://169.254.169.254/latest/meta-data/",
        "https://169.254.169.254/",
        "http://169.254.0.1:8080/x",
        "http://[fe80::1]/",
        "http://[fd00:ec2::254]/latest/meta-data/",
        "http://[::ffff:169.254.169.254]/",
        # zone ids on IP literals, including one getaddrinfo rejects outright
        "http://[::ffff:169.254.169.254%2500000000001]/",
        "http://[fe80::1%25eth0]/",
    ],
)
def test_blocks_link_local_and_metadata_addresses(url: str) -> None:
    with pytest.raises(UnsafeUrlError):
        validate_outbound_url(url, parameter_name="target")


@pytest.mark.parametrize(
    "url",
    [
        "ftp://example.com/file",
        "file:///etc/passwd",
        "gopher://example.com/",
        "example.com/no-scheme",
        "http:///no-host",
        "http://example.com:notaport/",
        f"http://{'a' * 70}.example.com/",
    ],
)
def test_rejects_non_http_or_malformed_urls(url: str) -> None:
    with pytest.raises(UnsafeUrlError):
        validate_outbound_url(url)


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1:1080/mockserver",
        "http://localhost:3000/",
        "https://10.1.2.3/internal",
        "http://192.168.1.10/",
        "http://[::1]/",
        "https://93.184.216.34/",
        # RFC 2606 guarantees this never resolves: the request fails by itself.
        "https://does-not-exist.invalid/",
    ],
)
def test_allows_loopback_private_public_and_unresolvable(url: str) -> None:
    validate_outbound_url(url)


def test_blocks_hostname_that_resolves_to_metadata_address(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_getaddrinfo(
        host: str, port: int, **kwargs: Any
    ) -> List[Tuple[Any, Any, Any, str, Tuple[str, int]]]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)

    with pytest.raises(UnsafeUrlError) as error:
        validate_outbound_url("https://metadata.example.com/", parameter_name="url")

    assert "169.254.169.254" in str(error.value)


def test_blocks_when_any_resolved_address_is_link_local(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_getaddrinfo(
        host: str, port: int, **kwargs: Any
    ) -> List[Tuple[Any, Any, Any, str, Tuple[str, int]]]:
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", port)),
        ]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)

    with pytest.raises(UnsafeUrlError):
        validate_outbound_url("https://mixed.example.com/")


def test_error_is_a_value_error_naming_the_parameter() -> None:
    with pytest.raises(ValueError, match="token_url"):
        validate_outbound_url("http://169.254.169.254/", parameter_name="token_url")
