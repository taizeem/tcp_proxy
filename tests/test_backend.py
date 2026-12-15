import errno
import socket

import pytest

from tcp_proxy.backend import BackendConnectError, connect_backend
from tcp_proxy.server import Listener


@pytest.fixture
def backend():
    with Listener("127.0.0.1", 0) as lst:
        yield lst


def test_connects_to_listening_backend(backend: Listener) -> None:
    with connect_backend(*backend.address, timeout=2) as sock:
        conn, _ = backend.accept()
        with conn:
            assert sock.getpeername() == backend.address
            sock.sendall(b"ping")
            assert conn.recv(4) == b"ping"


def test_returned_socket_is_blocking_without_timeout(backend: Listener) -> None:
    with connect_backend(*backend.address, timeout=2) as sock:
        assert sock.gettimeout() is None


def test_connection_refused(unused_port: int) -> None:
    with pytest.raises(BackendConnectError) as info:
        connect_backend("127.0.0.1", unused_port, timeout=2)
    assert "refused" in info.value.reason
    assert isinstance(info.value.__cause__, ConnectionRefusedError)


def test_backend_closing_is_seen_as_eof(backend: Listener) -> None:
    with connect_backend(*backend.address, timeout=2) as sock:
        conn, _ = backend.accept()
        conn.close()
        assert sock.recv(1) == b""  # b"" means the peer sent FIN


# DNS failures, timeouts and unreachable networks are hard to trigger reliably
# on a test machine, so we make create_connection raise the errors the OS would.
@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (socket.gaierror(socket.EAI_NONAME, "Name or service not known"), "DNS"),
        (TimeoutError("timed out"), "timed out"),
        (OSError(errno.ENETUNREACH, "Network is unreachable"), "unreachable"),
    ],
)
def test_connect_failures_are_translated(
    monkeypatch: pytest.MonkeyPatch, error: OSError, expected: str
) -> None:
    def fake_create_connection(*args: object, **kwargs: object) -> socket.socket:
        raise error

    monkeypatch.setattr(socket, "create_connection", fake_create_connection)

    with pytest.raises(BackendConnectError) as info:
        connect_backend("backend.example", 9000, timeout=1)

    assert expected in info.value.reason
    assert info.value.__cause__ is error