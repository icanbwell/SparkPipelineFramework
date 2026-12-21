"""HTTP GET that validates the URL, and every redirect hop, before connecting."""

from typing import Any
from urllib.parse import urljoin

import requests
from requests import Response

from spark_pipeline_framework.utilities.url_validator.outbound_url_validator import (
    validate_outbound_url,
)

DEFAULT_MAX_REDIRECTS = 10


def get_with_validated_redirects(
    url: str,
    *,
    parameter_name: str = "url",
    max_redirects: int = DEFAULT_MAX_REDIRECTS,
    **kwargs: Any,
) -> Response:
    """
    `requests.get` that follows redirects like `requests` does, but runs
    `validate_outbound_url` on the URL and on every redirect target first, so a
    public URL cannot bounce the request to a link-local / metadata address.

    :param url: URL to request
    :param parameter_name: name used in `UnsafeUrlError` messages
    :param max_redirects: redirect hops to follow before raising `TooManyRedirects`
    :param kwargs: passed to `requests.get` (e.g. headers, stream, timeout)
    """
    current_url = url
    for _ in range(max_redirects + 1):
        validate_outbound_url(current_url, parameter_name=parameter_name)
        response = requests.get(current_url, allow_redirects=False, **kwargs)
        if not response.is_redirect:
            return response
        response.close()
        current_url = urljoin(current_url, response.headers["Location"])
    raise requests.exceptions.TooManyRedirects(
        f"Exceeded {max_redirects} redirects for {parameter_name}"
    )
