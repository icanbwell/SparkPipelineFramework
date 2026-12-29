"""Guard for server-side requests to a caller-supplied URL.

Blocks link-local addresses, which include the cloud instance-metadata
endpoint (169.254.169.254 on AWS, Azure and GCP).  Loopback and private ranges
stay allowed: local mock servers and internal services are legitimate targets.

Limits: the host is resolved at validation time, so this does not defend against
DNS rebinding, and the caller is responsible for not following redirects to an
unvalidated target.
"""

import ipaddress
import socket
from typing import Union
from urllib.parse import urlparse

_ALLOWED_SCHEMES = frozenset({"http", "https"})
_DEFAULT_PORTS = {"http": 80, "https": 443}

_BLOCKED_NETWORKS = (
    ipaddress.ip_network("169.254.0.0/16"),  # IPv4 link-local, incl. metadata
    ipaddress.ip_network("fe80::/10"),  # IPv6 link-local
    ipaddress.ip_network("fd00:ec2::/32"),  # AWS metadata over IPv6 (fd00:ec2::254)
)


class UnsafeUrlError(ValueError):
    """Raised when a URL is not safe to send a server-side request to."""

    def __init__(self, parameter_name: str, reason: str) -> None:
        super().__init__(f"{parameter_name} {reason}. Refusing to send a request.")
        self.parameter_name = parameter_name
        self.reason = reason


def _is_blocked(address: Union[ipaddress.IPv4Address, ipaddress.IPv6Address]) -> bool:
    effective: Union[ipaddress.IPv4Address, ipaddress.IPv6Address] = address
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        effective = address.ipv4_mapped
    return any(effective in network for network in _BLOCKED_NETWORKS)


def _ip_literal(
    host: str,
) -> Union[ipaddress.IPv4Address, ipaddress.IPv6Address, None]:
    """The address if `host` is an IP literal (any IPv6 zone id is dropped), else None."""
    try:
        return ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return None


def _raise_if_blocked(
    address: Union[ipaddress.IPv4Address, ipaddress.IPv6Address], parameter_name: str
) -> None:
    if _is_blocked(address):
        raise UnsafeUrlError(
            parameter_name, f"resolves to a blocked link-local address ({address})"
        )


def validate_outbound_url(url: str, *, parameter_name: str = "url") -> None:
    """
    Raise `UnsafeUrlError` (a `ValueError`) if `url` is not http(s), has no host,
    or resolves to a link-local / cloud-metadata address.  A host that does not
    resolve passes: the request itself will fail, so there is nothing to protect.

    :param url: URL about to be requested
    :param parameter_name: name used in the error message
    """
    parts = urlparse(url)
    scheme = parts.scheme.lower()
    if scheme not in _ALLOWED_SCHEMES:
        raise UnsafeUrlError(
            parameter_name, f"must be an http or https URL, got scheme {scheme!r}"
        )
    host = parts.hostname
    if not host:
        raise UnsafeUrlError(parameter_name, "must include a host")
    try:
        port = parts.port or _DEFAULT_PORTS[scheme]
    except ValueError:
        raise UnsafeUrlError(parameter_name, "has an invalid port") from None

    # An IP literal is checked directly: a malformed zone id (e.g. "%2500000000001")
    # makes getaddrinfo fail, which must not let the address through.
    literal = _ip_literal(host)
    if literal is not None:
        _raise_if_blocked(literal, parameter_name)
        return

    try:
        resolved = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return
    except UnicodeError:
        # e.g. a hostname label over 63 characters cannot be IDNA-encoded
        raise UnsafeUrlError(parameter_name, "has an invalid host name") from None

    for _family, _type, _proto, _canonname, sockaddr in resolved:
        address = ipaddress.ip_address(str(sockaddr[0]).split("%", 1)[0])
        _raise_if_blocked(address, parameter_name)
