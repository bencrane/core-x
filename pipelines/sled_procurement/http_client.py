"""Session-aware adapter over `pipelines._lib.rate_governor.RateGovernor.request`."""

from __future__ import annotations

import socket
from collections.abc import Callable

import requests

from pipelines._lib.rate_governor import RateGovernor, ThrottleHalt


def dns_resolves(hostname: str) -> bool:
    """Fast local DNS pre-check (zero HTTP traffic to upstream) for candidate subdomains."""
    try:
        socket.getaddrinfo(hostname, 443, type=socket.SOCK_STREAM)
        return True
    except OSError:
        return False


def governed_call(gov: RateGovernor, fn: Callable[[], requests.Response]) -> requests.Response:
    """Execute `fn()` (e.g. `lambda: sess.get(...)` or `lambda: sess.post(...)`) through
    `RateGovernor.request`, enforcing token-bucket pacing, warm-up ramp, and 403/429 circuit breaker."""
    out = gov.request(lambda _hdrs: fn())
    if out.halt:
        raise ThrottleHalt(gov.host, f"Circuit breaker halt on {gov.host} (status={out.status_code})")
    if out.response is None:
        raise requests.RequestException(out.error or f"Transport failure on {gov.host}")
    return out.response  # type: ignore[return-value]
