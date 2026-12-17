"""Per-client handling: pair a client connection with a backend connection."""

from __future__ import annotations

import functools
import logging
import socket
import time

from tcp_proxy.backend import (
    DEFAULT_CONNECT_TIMEOUT,
    BackendConnectError,
    connect_backend,
)
from tcp_proxy.forwarding import relay
from tcp_proxy.server import Address, ClientHandler

logger = logging.getLogger(__name__)


def _format_peer(sock: socket.socket) -> str:
    try:
        host, port = sock.getpeername()[:2]
    except OSError:  # the peer may already have reset the connection
        return "<disconnected>"
    return f"{host}:{port}"


def handle_client(
    client_sock: socket.socket,
    client_addr: Address,
    backend_host: str,
    backend_port: int,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
) -> None:
    """Connect to the backend and forward traffic until the connection ends."""
    try:
        backend_sock = connect_backend(backend_host, backend_port, connect_timeout)
    except BackendConnectError as exc:
        logger.error("client %s:%d: %s", *client_addr, exc)
        client_sock.close()  # the client sees EOF: that's all we can tell it
        return

    with client_sock, backend_sock:  # both sockets are closed on exit
        proxy_host, proxy_port = backend_sock.getsockname()[:2]
        logger.info(
            "client %s:%d -> proxy | proxy %s:%d -> backend %s",
            *client_addr,
            proxy_host,
            proxy_port,
            _format_peer(backend_sock),
        )
        started = time.monotonic()
        result = relay(client_sock, backend_sock)
        logger.info(
            "client %s:%d finished in %.2fs: %d bytes to backend, %d bytes to client",
            *client_addr,
            time.monotonic() - started,
            result.a_to_b,
            result.b_to_a,
        )


def make_handler(
    backend_host: str,
    backend_port: int,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
) -> ClientHandler:
    """Build a ``ClientHandler`` with the backend settings filled in."""
    return functools.partial(
        handle_client,
        backend_host=backend_host,
        backend_port=backend_port,
        connect_timeout=connect_timeout,
    )