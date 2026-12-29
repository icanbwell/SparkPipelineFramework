"""HTTP GET that validates the URL, and every redirect hop, before connecting."""

from typing import Any

import requests
from requests import PreparedRequest, Response
from requests.sessions import DEFAULT_REDIRECT_LIMIT

from spark_pipeline_framework.utilities.url_validator.outbound_url_validator import (
    validate_outbound_url,
)


class _ValidatingSession(requests.Session):
    """
    A `requests.Session` that runs `validate_outbound_url` on every request it
    sends.  `Session` sends each redirect hop through `send`, so redirects keep
    the stock `requests` behaviour (cookie jar, method rewrite, auth stripping on
    cross-host hops, Location decoding) while each target is checked first.
    """

    def __init__(self, parameter_name: str) -> None:
        super().__init__()
        self._parameter_name = parameter_name

    def send(self, request: PreparedRequest, **kwargs: Any) -> Response:
        validate_outbound_url(request.url or "", parameter_name=self._parameter_name)
        return super().send(request, **kwargs)


def get_with_validated_redirects(
    url: str,
    *,
    parameter_name: str = "url",
    max_redirects: int = DEFAULT_REDIRECT_LIMIT,
    **kwargs: Any,
) -> Response:
    """
    `requests.get` that runs `validate_outbound_url` on the URL and on every
    redirect target before connecting, so a public URL cannot bounce the request
    to a link-local / metadata address.  Otherwise identical to `requests.get`.

    :param url: URL to request
    :param parameter_name: name used in `UnsafeUrlError` messages
    :param max_redirects: redirect hops to follow before `TooManyRedirects`
    :param kwargs: passed to `requests.get` (e.g. headers, stream, timeout)
    """
    with _ValidatingSession(parameter_name) as session:
        session.max_redirects = max_redirects
        return session.get(url, **kwargs)
