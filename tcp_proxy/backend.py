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


def connect_backend(
    host: str, port: int, timeout: float = DEFAULT_CONNECT_TIMEOUT
) -> socket.socket:
    """Resolve ``host`` and connect to it, returning a blocking socket.

    ``timeout`` limits each connection attempt (not DNS resolution, and not
    the total across several resolved addresses).
    """
    try:
        sock = socket.create_connection((host, port), timeout=timeout)
    except socket.gaierror as exc:
        raise BackendConnectError(
            host, port, f"DNS resolution failed ({exc.strerror})"
        ) from exc
    except TimeoutError as exc:
        raise BackendConnectError(host, port, f"timed out after {timeout}s") from exc
    except ConnectionRefusedError as exc:
        raise BackendConnectError(host, port, "connection refused") from exc
    except OSError as exc:  # unreachable network/host, etc.
        raise BackendConnectError(host, port, exc.strerror or str(exc)) from exc

    # create_connection left the connect timeout on the socket. Established
    
    sock.settimeout(None)
    logger.debug("connected to backend %s:%d", host, port)
    return sock