import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Generator, List

import pytest

from spark_pipeline_framework.utilities.file_downloader.file_downloader import (
    ThrowOnErrorOpener,
)
from spark_pipeline_framework.utilities.url_validator.outbound_url_validator import (
    UnsafeUrlError,
)

_REDIRECT_TO = ""
_REQUESTED: List[str] = []


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        _REQUESTED.append(self.path)
        if self.path == "/start":
            self.send_response(302)
            self.send_header("Location", _REDIRECT_TO)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = b"downloaded"
        self.send_response(200)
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
    _REQUESTED.clear()


def test_redirect_to_metadata_address_is_refused(base_url: str, tmp_path: Path) -> None:
    global _REDIRECT_TO
    _REDIRECT_TO = "http://169.254.169.254/latest/meta-data/"

    with pytest.raises(UnsafeUrlError):
        ThrowOnErrorOpener().retrieve(f"{base_url}/start", str(tmp_path / "out.bin"))

    assert _REQUESTED == ["/start"]


def test_redirect_to_allowed_target_still_downloads(
    base_url: str, tmp_path: Path
) -> None:
    global _REDIRECT_TO
    _REDIRECT_TO = f"{base_url}/file"
    target = tmp_path / "out.bin"

    ThrowOnErrorOpener().retrieve(f"{base_url}/start", str(target))

    assert target.read_bytes() == b"downloaded"
    assert _REQUESTED == ["/start", "/file"]
