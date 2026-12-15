"""Backend connectivity: open an outgoing TCP connection to the upstream server."""

from __future__ import annotations

import logging
import socket

logger = logging.getLogger(__name__)

DEFAULT_CONNECT_TIMEOUT = 5.0


class BackendConnectError(Exception):
    """The proxy could not establish a connection to the backend."""

    def __init__(self, host: str, port: int, reason: str) -> None:
        super().__init__(f"cannot connect to backend {host}:{port}: {reason}")
        self.host = host
        self.port = port
        self.reason = reason

def describe_connect_error(exc: OSError, timeout: float) -> str:
    """Turn a low-level connection error into a short, readable reason."""
    if isinstance(exc, socket.gaierror):
        return f"DNS resolution failed ({exc.strerror})"
    if isinstance(exc, TimeoutError):
        return f"timed out after {timeout}s"
    if isinstance(exc, ConnectionRefusedError):
        return "connection refused"
    return exc.strerror or str(exc)  # unreachable network/host, etc.

def connect_backend(
    host: str, port: int, timeout: float = DEFAULT_CONNECT_TIMEOUT
) -> socket.socket:
    """Resolve ``host`` and connect to it, returning a blocking socket.

    ``timeout`` limits each connection attempt (not DNS resolution, and not
    the total across several resolved addresses).
    """
    try:
        sock = socket.create_connection((host, port), timeout=timeout)
    except OSError as exc:
        raise BackendConnectError(
            host, port, describe_connect_error(exc, timeout)
        ) from exc

    # create_connection left the connect timeout on the socket. Established
    
    sock.settimeout(None)
    logger.debug("connected to backend %s:%d", host, port)
    return sock