import socket

import pytest

from tcp_proxy.connection import make_handler
from tcp_proxy.server import Listener


@pytest.fixture
def frontend():
    with Listener("127.0.0.1", 0) as lst:
        yield lst


@pytest.fixture
def backend():
    with Listener("127.0.0.1", 0) as lst:
        yield lst


def test_handler_connects_to_backend_and_closes_both(
    frontend: Listener, backend: Listener
) -> None:
    handler = make_handler(*backend.address, connect_timeout=2)

    with socket.create_connection(frontend.address, timeout=2) as client:
        proxy_side, client_addr = frontend.accept()
        handler(proxy_side, client_addr)

        # The backend received a connection from the proxy...
        conn, _ = backend.accept()
        with conn:
            assert conn.recv(1) == b""  # ...which the proxy then closed,
        assert client.recv(1) == b""  # and so was the client's.
        assert proxy_side.fileno() == -1  # -1 means "closed, fd released"


def test_unreachable_backend_closes_client_without_raising(
    frontend: Listener, unused_port: int
) -> None:
    handler = make_handler("127.0.0.1", unused_port, connect_timeout=2)

    with socket.create_connection(frontend.address, timeout=2) as client:
        proxy_side, client_addr = frontend.accept()
        handler(proxy_side, client_addr)  # must not raise

        assert client.recv(1) == b""
        assert proxy_side.fileno() == -1