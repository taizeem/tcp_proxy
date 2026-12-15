import asyncio
import contextlib
import socket
from collections.abc import AsyncIterator, Awaitable, Callable

import pytest

from tcp_proxy.async_proxy import open_backend, start_proxy
from tcp_proxy.backend import BackendConnectError
from tests.conftest import EchoServer

TIMEOUT = 10  # a failing test should fail, not hang

Address = tuple[str, int]
ProxyFactory = Callable[[Address], Awaitable[Address]]


async def read_until_eof(reader: asyncio.StreamReader) -> bytes:
    async with asyncio.timeout(TIMEOUT):
        return await reader.read()  # no size given: read until EOF


async def close(writer: asyncio.StreamWriter) -> None:
    writer.close()
    with contextlib.suppress(OSError):
        await writer.wait_closed()


def handler_tasks() -> list[asyncio.Task[object]]:
    """The running per-client tasks (one per connection the proxy is serving)."""
    return [
        task
        for task in asyncio.all_tasks()
        if getattr(task.get_coro(), "__qualname__", "") == "handle_client"
    ]


async def wait_for_no_handlers() -> None:
    """Proves every connection was fully cleaned up."""
    async with asyncio.timeout(TIMEOUT):
        while handler_tasks():
            await asyncio.sleep(0.01)


@pytest.fixture
async def proxy() -> AsyncIterator[ProxyFactory]:
    """Start a proxy for a given backend address; returns the proxy's address."""
    servers: list[asyncio.Server] = []

    async def start(backend_address: Address) -> Address:
        server = await start_proxy("127.0.0.1", 0, *backend_address, connect_timeout=2)
        servers.append(server)
        host, port = server.sockets[0].getsockname()[:2]
        return host, port

    yield start
    for server in servers:
        server.close()


# --- open_backend -----------------------------------------------------------


async def test_open_backend_connects(echo_server: EchoServer) -> None:
    reader, writer = await open_backend(*echo_server.address, timeout=2)
    writer.write(b"ping")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(4) == b"ping"  # recv() loop, built in
    await close(writer)


async def test_open_backend_connection_refused(unused_port: int) -> None:
    with pytest.raises(BackendConnectError) as info:
        await open_backend("127.0.0.1", unused_port, timeout=2)
    assert "refused" in info.value.reason


async def test_open_backend_dns_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fail(*args: object, **kwargs: object) -> None:
        raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")

    monkeypatch.setattr(asyncio, "open_connection", fail)
    with pytest.raises(BackendConnectError) as info:
        await open_backend("backend.example", 9000, timeout=1)
    assert "DNS" in info.value.reason


async def test_open_backend_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    async def never_connects(*args: object, **kwargs: object) -> None:
        await asyncio.sleep(3600)

    monkeypatch.setattr(asyncio, "open_connection", never_connects)
    with pytest.raises(BackendConnectError) as info:
        await open_backend("backend.example", 9000, timeout=0.05)
    assert "timed out" in info.value.reason


# --- the proxy end to end -----------------------------------------------------


async def test_echo_round_trip(proxy: ProxyFactory, echo_server: EchoServer) -> None:
    host, port = await proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(host, port)
    writer.write(b"hello")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(5) == b"hello"
    await close(writer)
    await wait_for_no_handlers()


async def test_idle_client_does_not_block_other_clients(
    proxy: ProxyFactory, echo_server: EchoServer
) -> None:
    # With the blocking proxy this test would hang: the idle client held the
    # only handler while everyone else waited in the accept queue.
    host, port = await proxy(echo_server.address)
    _, idle_writer = await asyncio.open_connection(host, port)  # says nothing

    reader, writer = await asyncio.open_connection(host, port)
    writer.write(b"ping")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(4) == b"ping"

    await close(writer)
    await close(idle_writer)
    await wait_for_no_handlers()


async def test_many_simultaneous_clients(
    proxy: ProxyFactory, echo_server: EchoServer
) -> None:
    host, port = await proxy(echo_server.address)

    async def one_client(i: int) -> None:
        payload = f"client-{i}|".encode() * 2000  # distinct data per client
        reader, writer = await asyncio.open_connection(host, port)
        writer.write(payload)
        writer.write_eof()
        assert await read_until_eof(reader) == payload  # no cross-talk
        await close(writer)

    await asyncio.gather(*(one_client(i) for i in range(50)))
    await wait_for_no_handlers()


async def test_half_close_still_receives_reply(
    proxy: ProxyFactory, echo_server: EchoServer
) -> None:
    host, port = await proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(host, port)
    writer.write(b"one shot")
    writer.write_eof()  # done sending, still listening
    assert await read_until_eof(reader) == b"one shot"
    await close(writer)
    await wait_for_no_handlers()


async def test_large_transfer(proxy: ProxyFactory, echo_server: EchoServer) -> None:
    host, port = await proxy(echo_server.address)
    payload = bytes(range(256)) * 16_000  # about 4 MB, far beyond kernel buffers
    reader, writer = await asyncio.open_connection(host, port)

    async def send() -> None:
        writer.write(payload)
        await writer.drain()  # backpressure applies to our test client too
        writer.write_eof()

    # Send and receive concurrently, or the buffers on the path fill and stall.
    async with asyncio.TaskGroup() as group:
        group.create_task(send())
        received = group.create_task(read_until_eof(reader))

    assert received.result() == payload
    await close(writer)
    await wait_for_no_handlers()


async def test_backend_closing_is_seen_by_client(proxy: ProxyFactory) -> None:
    async def hang_up(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.close()

    backend = await asyncio.start_server(hang_up, "127.0.0.1", 0)
    try:
        host, port = await proxy(backend.sockets[0].getsockname()[:2])
        reader, writer = await asyncio.open_connection(host, port)
        assert await read_until_eof(reader) == b""  # the EOF was passed on
        # The proxy relays half-close faithfully, so it now waits for *our* EOF.
        await close(writer)
        await wait_for_no_handlers()
    finally:
        backend.close()


async def test_client_disconnect_is_passed_to_backend(proxy: ProxyFactory) -> None:
    backend_saw_eof = asyncio.Event()

    async def backend_handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        with contextlib.suppress(OSError):
            await reader.read()  # returns when the proxy forwards the client's EOF
        backend_saw_eof.set()
        writer.close()

    backend = await asyncio.start_server(backend_handler, "127.0.0.1", 0)
    try:
        host, port = await proxy(backend.sockets[0].getsockname()[:2])
        _, writer = await asyncio.open_connection(host, port)
        writer.write(b"x")
        await close(writer)
        async with asyncio.timeout(TIMEOUT):
            await backend_saw_eof.wait()
        await wait_for_no_handlers()
    finally:
        backend.close()


async def test_unreachable_backend_closes_client(
    proxy: ProxyFactory, unused_port: int
) -> None:
    host, port = await proxy(("127.0.0.1", unused_port))
    reader, writer = await asyncio.open_connection(host, port)
    assert await read_until_eof(reader) == b""  # accepted, then hung up
    await close(writer)
    await wait_for_no_handlers()


async def test_cancelled_handler_closes_both_connections(proxy: ProxyFactory) -> None:
    backend_connected = asyncio.Event()
    backend_closed = asyncio.Event()

    async def backend_handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        backend_connected.set()
        with contextlib.suppress(OSError):
            await reader.read()  # wait until the proxy closes its side
        backend_closed.set()
        writer.close()

    backend = await asyncio.start_server(backend_handler, "127.0.0.1", 0)
    try:
        host, port = await proxy(backend.sockets[0].getsockname()[:2])
        reader, writer = await asyncio.open_connection(host, port)
        async with asyncio.timeout(TIMEOUT):
            await backend_connected.wait()  # the proxy is now relaying

        tasks = handler_tasks()
        assert tasks
        for task in tasks:
            task.cancel()  # CancelledError is raised at the handler's await
        await asyncio.gather(*tasks, return_exceptions=True)

        async with asyncio.timeout(TIMEOUT):
            await backend_closed.wait()  # the finally block closed the backend...
        assert await read_until_eof(reader) == b""  # ...and the client
        await close(writer)
        assert handler_tasks() == []
    finally:
        backend.close()