import socket
import threading

import pytest

from tcp_proxy.connection import make_handler
from tcp_proxy.server import Listener
from tests.conftest import EchoServer


def read_until_eof(sock: socket.socket) -> bytes:
    parts: list[bytes] = []
    while chunk := sock.recv(65536):
        parts.append(chunk)
    return b"".join(parts)


@pytest.fixture
def frontend():
    with Listener("127.0.0.1", 0) as lst:
        yield lst


def connect_through_proxy(
    frontend: Listener, backend_address: tuple[str, int]
) -> tuple[socket.socket, socket.socket, threading.Thread]:
    """Connect a client and run the handler for it in a background thread."""
    handler = make_handler(*backend_address, connect_timeout=2)
    client = socket.create_connection(frontend.address, timeout=10)
    proxy_side, client_addr = frontend.accept()
    thread = threading.Thread(target=handler, args=(proxy_side, client_addr), daemon=True)
    thread.start()
    return client, proxy_side, thread


def test_echo_round_trip(frontend: Listener, echo_server: EchoServer) -> None:
    client, _, thread = connect_through_proxy(frontend, echo_server.address)
    with client:
        client.sendall(b"hello")
        assert client.recv(5) == b"hello"
    thread.join(timeout=5)
    assert not thread.is_alive()


def test_many_small_chunks_arrive_intact(frontend: Listener, echo_server: EchoServer) -> None:
    client, _, thread = connect_through_proxy(frontend, echo_server.address)
    chunks = [b"%03d|" % i for i in range(200)]
    with client:
        for chunk in chunks:
            client.sendall(chunk)
        client.shutdown(socket.SHUT_WR)
        assert read_until_eof(client) == b"".join(chunks)
    thread.join(timeout=5)


def test_large_transfer_through_proxy(frontend: Listener, echo_server: EchoServer) -> None:
    client, _, thread = connect_through_proxy(frontend, echo_server.address)
    payload = bytes(range(256)) * 16_000  # about 4 MB

    def send_all() -> None:
        client.sendall(payload)
        client.shutdown(socket.SHUT_WR)

    # Send and receive at the same time. Sending everything first would
    # deadlock once all the buffers on the path are full.
    sender = threading.Thread(target=send_all)
    sender.start()
    with client:
        assert read_until_eof(client) == payload
    sender.join(timeout=5)
    thread.join(timeout=5)


def test_client_half_close_still_receives_reply(
    frontend: Listener, echo_server: EchoServer
) -> None:
    client, _, thread = connect_through_proxy(frontend, echo_server.address)
    with client:
        client.sendall(b"one shot")
        client.shutdown(socket.SHUT_WR)  # like: echo "one shot" | nc ...
        assert read_until_eof(client) == b"one shot"
    thread.join(timeout=5)
    assert not thread.is_alive()


def test_client_disconnect_releases_both_sockets(
    frontend: Listener, echo_server: EchoServer
) -> None:
    client, proxy_side, thread = connect_through_proxy(frontend, echo_server.address)
    client.sendall(b"x")
    client.close()
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert proxy_side.fileno() == -1  # closed, descriptor released


def test_backend_closing_closes_client(frontend: Listener) -> None:
    with Listener("127.0.0.1", 0) as backend:
        client, _, thread = connect_through_proxy(frontend, backend.address)
        conn, _ = backend.accept()
        conn.close()  # backend hangs up
        with client:
            assert client.recv(1) == b""
        thread.join(timeout=5)
        assert not thread.is_alive()


def test_unreachable_backend_closes_client_without_raising(
    frontend: Listener, unused_port: int
) -> None:
    client, proxy_side, thread = connect_through_proxy(frontend, ("127.0.0.1", unused_port))
    with client:
        assert client.recv(1) == b""
    thread.join(timeout=5)
    assert proxy_side.fileno() == -1