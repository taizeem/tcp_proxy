"""Fault injection: resets, dead and unresponsive backends, slow clients, leaks."""

import asyncio
import os
import socket
import struct
import time
from collections.abc import Awaitable, Callable

import pytest

from tcp_proxy.async_proxy import Proxy
from tcp_proxy.stats import Outcome
from tests.conftest import EchoServer
from tests.helpers import (
    TIMEOUT,
    close,
    read_until_eof,
    wait_for_active,
    wait_until,
)

MakeProxy = Callable[..., Awaitable[Proxy]]

BLACKHOLE_PORT = 9  # the "backend" that never answers (see the fixture below)


def reset_connection(writer: asyncio.StreamWriter) -> None:
    """Close with RST instead of FIN, the way a crashed peer looks."""
    sock = writer.get_extra_info("socket")
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()


async def read_until_end(reader: asyncio.StreamReader) -> bytes:
    """Read until EOF, treating a connection reset as the end too."""
    parts: list[bytes] = []
    try:
        async with asyncio.timeout(TIMEOUT):
            while chunk := await reader.read(65536):
                parts.append(chunk)
    except ConnectionResetError:
        pass
    return b"".join(parts)


# --- backends that go away ------------------------------------------------------


async def test_backend_reset_mid_connection(make_proxy: MakeProxy) -> None:
    async def backend(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(b"partial reply")
        await writer.drain()
        await asyncio.sleep(0.05)
        reset_connection(writer)  # the backend "crashes"

    server = await asyncio.start_server(backend, "127.0.0.1", 0)
    try:
        proxy = await make_proxy(server.sockets[0].getsockname()[:2])
        reader, writer = await asyncio.open_connection(*proxy.address)
        await read_until_end(reader)  # the client sees the connection end...
        await close(writer)
        await wait_for_active(proxy, 0)  # ...and the proxy cleaned up by itself
        snap = proxy.stats()
        assert snap.count(Outcome.RESET) == 1
        assert snap.failed == 1
    finally:
        server.close()


async def test_backend_shutdown_closes_every_client(make_proxy: MakeProxy) -> None:
    backend_writers: list[asyncio.StreamWriter] = []
    all_connected = asyncio.Event()

    async def backend(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        backend_writers.append(writer)  # keep the connection open for now
        if len(backend_writers) == 3:
            all_connected.set()

    server = await asyncio.start_server(backend, "127.0.0.1", 0)
    try:
        proxy = await make_proxy(server.sockets[0].getsockname()[:2])
        clients = [await asyncio.open_connection(*proxy.address) for _ in range(3)]
        async with asyncio.timeout(TIMEOUT):
            await all_connected.wait()

        for writer in backend_writers:  # the backend shuts down
            writer.close()
        for reader, _ in clients:
            assert await read_until_end(reader) == b""  # every client sees EOF
        for _, writer in clients:
            await close(writer)
        await wait_for_active(proxy, 0)

        snap = proxy.stats()
        assert snap.finished == 3
        assert snap.failed == 0  # a clean backend close is not a failure
    finally:
        server.close()


# --- clients that go away -------------------------------------------------------


async def test_client_reset_during_a_large_upload(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    _, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"x" * 5_000_000)  # far more than the buffers can swallow at once
    await asyncio.sleep(0.05)  # let the transfer get under way
    reset_connection(writer)

    await wait_until(lambda: proxy.stats().finished == 1)
    assert proxy.active_connections == 0


# --- backends that never answer ----------------------------------------------------


@pytest.fixture
def blackhole(monkeypatch: pytest.MonkeyPatch) -> None:
    """Connecting to BLACKHOLE_PORT hangs forever, like a SYN a firewall drops."""
    real_open_connection = asyncio.open_connection

    async def selective(host: str, port: int, *args: object, **kwargs: object):  # type: ignore[no-untyped-def]
        if port == BLACKHOLE_PORT:
            await asyncio.sleep(3600)
        return await real_open_connection(host, port, *args, **kwargs)

    monkeypatch.setattr(asyncio, "open_connection", selective)


@pytest.mark.usefixtures("blackhole")
async def test_unresponsive_backend_fails_within_the_connect_timeout(
    make_proxy: MakeProxy,
) -> None:
    proxy = await make_proxy(("127.0.0.1", BLACKHOLE_PORT), connect_timeout=0.3)
    reader, writer = await asyncio.open_connection(*proxy.address)

    started = time.monotonic()
    assert await read_until_eof(reader) == b""  # accepted, then hung up
    assert 0.25 <= time.monotonic() - started < 3  # bounded by the timeout

    await close(writer)
    await wait_for_active(proxy, 0)
    assert proxy.stats().count(Outcome.BACKEND_FAILED) == 1


@pytest.mark.usefixtures("blackhole")
async def test_unresponsive_backend_is_skipped_by_failover(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(
        ("127.0.0.1", BLACKHOLE_PORT),  # first in the rotation
        extra_backends=[echo_server.address],
        connect_timeout=0.3,
    )
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"hello")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(5) == b"hello"  # served by the second backend
    assert not proxy.pool.backends[0].healthy
    await close(writer)
    await wait_for_active(proxy, 0)
    assert proxy.stats().count(Outcome.BACKEND_FAILED) == 0


# --- slow clients -----------------------------------------------------------------


async def test_a_client_that_never_reads_stalls_the_sender(make_proxy: MakeProxy) -> None:
    total = 512 * 1024 * 1024
    chunk = b"x" * 65536
    sent = 0

    async def flood(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal sent
        try:
            while sent < total:
                writer.write(chunk)
                await writer.drain()  # blocks once the pressure reaches this far
                sent += len(chunk)
        except OSError:
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(flood, "127.0.0.1", 0)
    try:
        proxy = await make_proxy(server.sockets[0].getsockname()[:2])
        _, writer = await asyncio.open_connection(*proxy.address)  # never reads

        await asyncio.sleep(1.0)  # long enough to fill every buffer on the path
        first = sent
        await asyncio.sleep(0.5)
        second = sent

        # Backpressure: the stream stopped, and far short of what was on offer.
        # (An unbounded proxy buffer would have let all 512 MiB through.)
        assert first == second, "the sender is still making progress"
        assert second < total // 4, f"{second:,} bytes were absorbed"

        reset_connection(writer)  # the slow client finally gives up
        await wait_until(lambda: proxy.stats().finished == 1)
        assert proxy.active_connections == 0
    finally:
        server.close()


async def test_slow_reader_receives_everything_intact(make_proxy: MakeProxy) -> None:
    payload = os.urandom(24 * 1024 * 1024)  # well beyond the kernel buffers

    async def backend(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(payload)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(backend, "127.0.0.1", 0)
    try:
        proxy = await make_proxy(server.sockets[0].getsockname()[:2])
        reader, writer = await asyncio.open_connection(*proxy.address)

        parts: list[bytes] = []
        async with asyncio.timeout(TIMEOUT * 3):
            while chunk := await reader.read(65536):
                parts.append(chunk)
                await asyncio.sleep(0.001)  # a client that reads slowly
        assert b"".join(parts) == payload  # nothing lost, nothing reordered

        await close(writer)
        await wait_for_active(proxy, 0)
        assert proxy.stats().count(Outcome.COMPLETED) == 1
    finally:
        server.close()


# --- resource leaks ---------------------------------------------------------------


def open_fds() -> int:
    return len(os.listdir("/proc/self/fd"))


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="needs Linux /proc")
async def test_descriptors_are_released_whatever_way_connections_end(
    make_proxy: MakeProxy, echo_server: EchoServer, unused_port: int
) -> None:
    good = await make_proxy(echo_server.address)
    bad = await make_proxy(("127.0.0.1", unused_port))  # every connect is refused

    async def round_trip() -> None:
        reader, writer = await asyncio.open_connection(*good.address)
        writer.write(b"hi")
        async with asyncio.timeout(TIMEOUT):
            await reader.readexactly(2)
        await close(writer)

    async def reset_mid_upload() -> None:
        _, writer = await asyncio.open_connection(*good.address)
        writer.write(b"x" * 100_000)
        reset_connection(writer)

    async def hang_up_immediately() -> None:
        _, writer = await asyncio.open_connection(*good.address)
        await close(writer)

    async def backend_down() -> None:
        reader, writer = await asyncio.open_connection(*bad.address)
        assert await read_until_eof(reader) == b""
        await close(writer)

    await round_trip()  # warm-up: anything created lazily exists before we measure
    await wait_until(lambda: good.stats().finished == 1)
    baseline = open_fds()

    kinds = (round_trip, reset_mid_upload, hang_up_immediately, backend_down)
    await asyncio.gather(*(kind() for _ in range(10) for kind in kinds))
    await wait_until(
        lambda: good.stats().finished == 31 and bad.stats().finished == 10
    )

    # A leak would cost at least one descriptor per connection (40 here); a
    # margin of 2 only absorbs unrelated bookkeeping. If this times out,
    # some ending path forgot to close a socket.
    await wait_until(lambda: open_fds() <= baseline + 2)