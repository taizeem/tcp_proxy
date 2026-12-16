import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable
import os
import signal
import sys

import pytest

from tcp_proxy.async_proxy import Proxy
from tcp_proxy.stats import Outcome
from tests.helpers import TIMEOUT, close, read_until_eof, wait_for_active
from tests.conftest import EchoServer

MakeProxy = Callable[..., Awaitable[Proxy]]
Address = tuple[str, int]
StartBackend = Callable[[bytes], Awaitable[Address]]


@pytest.fixture
async def named_backend() -> AsyncIterator[StartBackend]:
    """Factory for backends that announce a one-byte name when you connect."""
    servers: list[asyncio.Server] = []

    async def start(name: bytes) -> Address:
        async def handler(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            writer.write(name)
            await writer.drain()
            with contextlib.suppress(OSError):
                await reader.read()  # until the proxy relays the client's EOF
            writer.close()

        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        servers.append(server)
        host, port = server.sockets[0].getsockname()[:2]
        return host, port

    yield start
    for server in servers:
        server.close()


async def who_answers(address: Address) -> bytes:
    """Connect through the proxy, read the backend's name, and hang up."""
    reader, writer = await asyncio.open_connection(*address)
    try:
        async with asyncio.timeout(TIMEOUT):
            return await reader.readexactly(1)
    finally:
        await close(writer)


async def test_clients_are_spread_round_robin(
    make_proxy: MakeProxy, named_backend: StartBackend
) -> None:
    a = await named_backend(b"A")
    b = await named_backend(b"B")
    proxy = await make_proxy(a, extra_backends=[b])

    # Each call returns only after the proxy has picked a backend for it.
    answers = [await who_answers(proxy.address) for _ in range(4)]
    assert answers == [b"A", b"B", b"A", b"B"]


async def test_failover_when_the_first_choice_is_down(
    make_proxy: MakeProxy, named_backend: StartBackend, unused_port: int
) -> None:
    alive = await named_backend(b"B")
    proxy = await make_proxy(("127.0.0.1", unused_port), extra_backends=[alive])
    dead = proxy.pool.backends[0]

    # The rotation puts the dead backend first: it is refused, and the client
    # is served by the second candidate without noticing.
    assert await who_answers(proxy.address) == b"B"
    assert not dead.healthy

    # Later clients skip the dead backend entirely.
    assert [await who_answers(proxy.address) for _ in range(3)] == [b"B"] * 3
    await wait_for_active(proxy, 0)
    snap = proxy.stats()
    assert snap.finished == 4
    assert snap.count(Outcome.BACKEND_FAILED) == 0  # failover hid every failure


async def test_a_backend_down_for_everyone_fails_the_client(
    make_proxy: MakeProxy, unused_port: int
) -> None:
    proxy = await make_proxy(("127.0.0.1", unused_port))
    reader, writer = await asyncio.open_connection(*proxy.address)
    assert await read_until_eof(reader) == b""
    await close(writer)
    await wait_for_active(proxy, 0)
    assert proxy.stats().count(Outcome.BACKEND_FAILED) == 1
    assert not proxy.pool.backends[0].healthy


async def test_unhealthy_backend_is_still_tried_when_nothing_else_is_left(
    make_proxy: MakeProxy, unused_port: int
) -> None:
    proxy = await make_proxy(("127.0.0.1", unused_port))  # default 10s cooldown
    reader, writer = await asyncio.open_connection(*proxy.address)
    assert await read_until_eof(reader) == b""  # first attempt: backend is down
    await close(writer)
    await wait_for_active(proxy, 0)
    assert not proxy.pool.backends[0].healthy

    # The backend comes back on the same port, well inside the cooldown.
    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(b"Z")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handler, "127.0.0.1", unused_port)
    try:
        assert await who_answers(proxy.address) == b"Z"  # panic mode tried it anyway
        assert proxy.pool.backends[0].healthy
    finally:
        server.close()



from tcp_proxy.async_proxy import check_backend, run_health_checks, serve
from tcp_proxy.pool import Backend, BackendPool
from tests.helpers import wait_until


async def hang_up(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    writer.close()


async def test_check_backend_reports_reachability(unused_port: int) -> None:
    server = await asyncio.start_server(hang_up, "127.0.0.1", 0)
    try:
        host, port = server.sockets[0].getsockname()[:2]
        assert await check_backend(Backend(host, port), timeout=2) is True
    finally:
        server.close()
    assert await check_backend(Backend("127.0.0.1", unused_port), timeout=2) is False


async def test_health_checks_detect_failure_and_recovery(unused_port: int) -> None:
    pool = BackendPool([("127.0.0.1", unused_port)], cooldown=60)
    backend = pool.backends[0]
    task = asyncio.create_task(run_health_checks(pool, interval=0.05, timeout=1))
    try:
        await wait_until(lambda: not backend.healthy)  # nothing listens yet

        server = await asyncio.start_server(hang_up, "127.0.0.1", unused_port)
        try:
            # Recovery is noticed by the next probe, long before the 60s cooldown.
            await wait_until(lambda: backend.healthy)
        finally:
            server.close()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.skipif(sys.platform == "win32", reason="needs Unix signal handling")
async def test_serve_runs_health_checks_until_shutdown(
    echo_server: "EchoServer", unused_port: int
) -> None:
    proxy = Proxy(
        "127.0.0.1", 0, *echo_server.address, extra_backends=[("127.0.0.1", unused_port)]
    )
    task = asyncio.create_task(serve(proxy, shutdown_grace=1, health_interval=0.05))
    await wait_until(lambda: not proxy.pool.backends[1].healthy)  # found by a probe

    os.kill(os.getpid(), signal.SIGTERM)
    async with asyncio.timeout(TIMEOUT):
        await task