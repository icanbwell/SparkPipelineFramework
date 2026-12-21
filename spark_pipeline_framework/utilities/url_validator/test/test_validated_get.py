import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, Dict, Generator, List, Tuple

import pytest
import requests

from spark_pipeline_framework.utilities.url_validator.outbound_url_validator import (
    UnsafeUrlError,
)
from spark_pipeline_framework.utilities.url_validator.validated_get import (
    get_with_validated_redirects,
)

# path -> (status, Location header or None); anything else answers 200 "ok"
_ROUTES: Dict[str, Tuple[int, str]] = {}
_HITS: List[str] = []


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        _HITS.append(self.path)
        status, location = _ROUTES.get(self.path, (200, ""))
        self.send_response(status)
        if location:
            self.send_header("Location", location)
        body = b"ok"
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture(scope="module")
def base_url() -> Generator[str, None, None]:
    server = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


@pytest.fixture(autouse=True)
def reset_state() -> None:
    _ROUTES.clear()
    _HITS.clear()


@pytest.mark.parametrize(
    "location",
    [
        "http://169.254.169.254/latest/meta-data/",
        "http://[fd00:ec2::254]/latest/meta-data/",
        "file:///etc/passwd",
    ],
)
def test_redirect_to_blocked_target_is_refused(base_url: str, location: str) -> None:
    _ROUTES["/start"] = (302, location)

    with pytest.raises(UnsafeUrlError):
        get_with_validated_redirects(f"{base_url}/start", timeout=5)

    # only the first hop was ever requested
    assert _HITS == ["/start"]


def test_blocked_first_url_is_refused_without_a_request() -> None:
    with pytest.raises(UnsafeUrlError):
        get_with_validated_redirects("http://169.254.169.254/", timeout=5)

    assert _HITS == []


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_follows_relative_and_absolute_redirects(base_url: str, status: int) -> None:
    _ROUTES["/start"] = (status, "/middle")
    _ROUTES["/middle"] = (status, f"{base_url}/final")

    response = get_with_validated_redirects(f"{base_url}/start", timeout=5)

    assert response.status_code == 200
    assert response.text == "ok"
    assert _HITS == ["/start", "/middle", "/final"]


def test_passes_request_arguments_through(base_url: str) -> None:
    response = get_with_validated_redirects(
        f"{base_url}/plain", stream=True, headers={"User-Agent": "test"}, timeout=5
    )

    assert response.status_code == 200
    assert response.raw is not None


def test_redirect_loop_raises_too_many_redirects(base_url: str) -> None:
    _ROUTES["/loop"] = (302, "/loop")

    with pytest.raises(requests.exceptions.TooManyRedirects):
        get_with_validated_redirects(f"{base_url}/loop", max_redirects=3, timeout=5)

    assert len(_HITS) == 4
