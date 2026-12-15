import socket

import pytest

from tcp_proxy.server import Address, Listener, serve_forever


@pytest.fixture
def listener():
    with Listener("127.0.0.1", 0) as lst:  # port 0: the OS picks a free port
        yield lst


def test_binds_to_requested_host_and_ephemeral_port(listener: Listener) -> None:
    host, port = listener.address
    assert host == "127.0.0.1"
    assert port > 0


def test_accepts_a_client_connection(listener: Listener) -> None:
    # connect() succeeds before accept() is called: the kernel completes
    # the handshake and parks the connection in the accept queue.
    with socket.create_connection(listener.address, timeout=2) as client:
        conn, addr = listener.accept()
        with conn:
            assert addr == client.getsockname()


def test_each_client_gets_its_own_socket(listener: Listener) -> None:
    with (
        socket.create_connection(listener.address, timeout=2) as c1,
        socket.create_connection(listener.address, timeout=2) as c2,
    ):
        conn1, addr1 = listener.accept()
        conn2, addr2 = listener.accept()
        with conn1, conn2:
            assert addr1 != addr2
            assert conn1.fileno() != conn2.fileno()
            assert {addr1, addr2} == {c1.getsockname(), c2.getsockname()}


def test_port_already_in_use_raises(listener: Listener) -> None:
    with pytest.raises(OSError):
        Listener(*listener.address).start()


def test_accept_before_start_raises() -> None:
    with pytest.raises(RuntimeError):
        Listener("127.0.0.1", 0).accept()


def test_close_is_idempotent() -> None:
    lst = Listener("127.0.0.1", 0)
    lst.start()
    lst.close()
    lst.close()
    assert lst.closed


def test_connection_refused_after_close() -> None:
    lst = Listener("127.0.0.1", 0)
    lst.start()
    address = lst.address
    lst.close()
    with pytest.raises(ConnectionRefusedError):  # the RST from Phase 2
        socket.create_connection(address, timeout=2)


def test_can_rebind_immediately_after_connection_closed() -> None:
    # The server closes the connection first, so it enters TIME_WAIT.
    # SO_REUSEADDR is what lets us bind to the same port again right away.
    first = Listener("127.0.0.1", 0)
    first.start()
    address = first.address
    with socket.create_connection(address, timeout=2) as client:
        conn, _ = first.accept()
        conn.close()
        client.recv(1)  # returns b"": we saw the server's FIN
    first.close()

    with Listener(*address):
        pass  # bind succeeded


def test_serve_forever_hands_clients_to_handler(listener: Listener) -> None:
    seen: list[Address] = []

    def handler(sock: socket.socket, addr: Address) -> None:
        seen.append(addr)
        sock.close()
        listener.close()  # makes the loop exit after this client

    with socket.create_connection(listener.address, timeout=2) as client:
        serve_forever(listener, handler)
        assert seen == [client.getsockname()]


def test_serve_forever_survives_handler_errors(listener: Listener) -> None:
    calls = 0

    def handler(sock: socket.socket, addr: Address) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError("boom")
        sock.close()
        listener.close()

    with (
        socket.create_connection(listener.address, timeout=2),
        socket.create_connection(listener.address, timeout=2),
    ):
        serve_forever(listener, handler)

    assert calls == 2