"""
Callback URL validation.

The "async" endpoint accepts an arbitrary callback_url and this service
will POST to it. Without guardrails, that's a textbook Server-Side
Request Forgery (SSRF) primitive: an attacker supplies a callback_url
pointing at an internal service (e.g. http://169.254.169.254/... cloud
metadata, or http://localhost:6379 redis, or an internal admin panel)
and uses this server as a proxy to reach it.

This module rejects callback URLs that resolve to private, loopback,
link-local, or otherwise non-public IP ranges. For local development
and for the load generator's own local callback receiver, set
ALLOW_LOCAL_CALLBACKS=1 to disable the check.
"""

from __future__ import annotations

import ipaddress
import os
import socket
from urllib.parse import urlparse

ALLOW_LOCAL_CALLBACKS = os.environ.get("ALLOW_LOCAL_CALLBACKS", "0") == "1"

_ALLOWED_SCHEMES = {"http", "https"}


class UnsafeCallbackURLError(ValueError):
    pass


def validate_callback_url(url: str) -> None:
    """Raises UnsafeCallbackURLError if the URL is not safe to call back to."""
    parsed = urlparse(url)

    if parsed.scheme not in _ALLOWED_SCHEMES:
        raise UnsafeCallbackURLError(f"Unsupported scheme: {parsed.scheme!r}")

    if not parsed.hostname:
        raise UnsafeCallbackURLError("callback_url has no hostname")

    if ALLOW_LOCAL_CALLBACKS:
        return

    try:
        # Resolve to catch DNS-rebinding-style tricks (hostname that looks
        # public but resolves to a private IP).
        infos = socket.getaddrinfo(parsed.hostname, None)
    except socket.gaierror as exc:
        raise UnsafeCallbackURLError(f"Could not resolve host: {exc}") from exc

    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if (
            ip.is_private
            or ip.is_loopback
            or ip.is_link_local
            or ip.is_reserved
            or ip.is_multicast
        ):
            raise UnsafeCallbackURLError(
                f"callback_url resolves to a non-public address ({ip})"
            )
