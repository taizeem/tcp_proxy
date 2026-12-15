import socket
import threading
from collections.abc import Iterator
from dataclasses import dataclass

import pytest

from tcp_proxy.forwarding import RelayResult, relay


def recv_exact(sock: socket.socket, n: int) -> bytes:
    """recv() until exactly n bytes arrived: one recv() is not guaranteed to."""
    parts: list[bytes] = []
    remaining = n
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise EOFError(f"connection closed with {remaining} bytes missing")
        parts.append(chunk)
        remaining -= len(chunk)
    return b"".join(parts)


def read_until_eof(sock: socket.socket) -> bytes:
    parts: list[bytes] = []
    while chunk := sock.recv(65536):
        parts.append(chunk)
    return b"".join(parts)


@dataclass
class Rig:
    client: socket.socket  # the test plays the client on this end
    backend: socket.socket  # the test plays the backend on this end
    thread: threading.Thread  # running relay() between the two proxy-side sockets
    results: list[RelayResult]


@pytest.fixture
def rig() -> Iterator[Rig]:
    client, proxy_client = socket.socketpair()
    proxy_backend, backend = socket.socketpair()
    results: list[RelayResult] = []
    thread = threading.Thread(
        target=lambda: results.append(relay(proxy_client, proxy_backend)), daemon=True
    )
    thread.start()
    client.settimeout(5)  # a failing test should fail, not hang
    backend.settimeout(5)

    yield Rig(client, backend, thread, results)

    client.close()
    backend.close()
    thread.join(timeout=5)
    proxy_client.close()
    proxy_backend.close()


def test_forwards_both_directions(rig: Rig) -> None:
    rig.client.sendall(b"request")
    assert recv_exact(rig.backend, 7) == b"request"
    rig.backend.sendall(b"response")
    assert recv_exact(rig.client, 8) == b"response"


def test_byte_stream_survives_arbitrary_chunking(rig: Rig) -> None:
    chunks = [b"alpha", b"", b"beta" * 1000, b"g", b"delta" * 5000]
    for chunk in chunks:
        rig.client.sendall(chunk)
    rig.client.shutdown(socket.SHUT_WR)
    # We compare the joined stream, never individual recv() results.
    assert read_until_eof(rig.backend) == b"".join(chunks)


def test_empty_payload_sends_nothing_and_is_not_eof(rig: Rig) -> None:
    rig.client.sendall(b"")
    rig.client.sendall(b"x")
    assert recv_exact(rig.backend, 1) == b"x"


def test_half_close_keeps_the_other_direction_open(rig: Rig) -> None:
    rig.client.sendall(b"query")
    rig.client.shutdown(socket.SHUT_WR)  # client is done sending, still listening

    assert read_until_eof(rig.backend) == b"query"  # EOF reached the backend
    rig.backend.sendall(b"late reply")  # the reply still gets through
    assert recv_exact(rig.client, 10) == b"late reply"

    rig.backend.shutdown(socket.SHUT_WR)
    assert rig.client.recv(1) == b""
    rig.thread.join(timeout=5)
    assert not rig.thread.is_alive()
    assert rig.results == [RelayResult(a_to_b=5, b_to_a=10)]


def test_large_transfer_exceeds_kernel_buffers(rig: Rig) -> None:
    payload = bytes(range(256)) * 20_000  # about 5 MB
    received: list[bytes] = []
    reader = threading.Thread(target=lambda: received.append(read_until_eof(rig.backend)))
    reader.start()  # must read concurrently, or the buffers fill and sendall blocks

    rig.client.sendall(payload)
    rig.client.shutdown(socket.SHUT_WR)
    reader.join(timeout=10)

    assert received == [payload]
    rig.backend.shutdown(socket.SHUT_WR)
    rig.thread.join(timeout=5)
    assert rig.results[0].a_to_b == len(payload)


def test_backend_disconnect_is_passed_to_client(rig: Rig) -> None:
    rig.backend.close()
    assert rig.client.recv(1) == b""  # the client sees EOF
    rig.client.close()
    rig.thread.join(timeout=5)
    assert not rig.thread.is_alive()


def test_writing_to_a_dead_backend_tears_everything_down(rig: Rig) -> None:
    rig.backend.close()
    rig.client.sendall(b"anyone there?")  # the proxy fails to forward this...
    rig.thread.join(timeout=5)  # ...and gives up on the whole connection
    assert not rig.thread.is_alive()