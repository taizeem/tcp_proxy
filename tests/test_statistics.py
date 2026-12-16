import asyncio
import logging
import socket
import struct
from collections.abc import Awaitable, Callable
import os
import signal
import sys

import pytest

from tcp_proxy.async_proxy import Proxy
from tcp_proxy.stats import Outcome
from tests.conftest import EchoServer
from tests.helpers import TIMEOUT, close, read_until_eof, wait_for_active

from tcp_proxy.async_proxy import serve

MakeProxy = Callable[..., Awaitable[Proxy]]


async def test_completed_connection_is_counted(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"hello")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(5) == b"hello"
    await close(writer)
    await wait_for_active(proxy, 0)

    snap = proxy.stats()
    assert snap.finished == 1
    assert snap.count(Outcome.COMPLETED) == 1
    assert snap.failed == 0
    assert (snap.bytes_to_backend, snap.bytes_to_client) == (5, 5)


async def test_bytes_are_counted_per_direction(make_proxy: MakeProxy) -> None:
    async def backend_handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await reader.read()  # until the proxy forwards the client's EOF
        writer.write(b"ok")
        await writer.drain()
        writer.close()

    backend = await asyncio.start_server(backend_handler, "127.0.0.1", 0)
    try:
        proxy = await make_proxy(backend.sockets[0].getsockname()[:2])
        reader, writer = await asyncio.open_connection(*proxy.address)
        writer.write(b"0123456789")
        writer.write_eof()
        assert await read_until_eof(reader) == b"ok"
        await close(writer)
        await wait_for_active(proxy, 0)

        snap = proxy.stats()
        assert (snap.bytes_to_backend, snap.bytes_to_client) == (10, 2)
        assert snap.count(Outcome.COMPLETED) == 1
    finally:
        backend.close()


async def test_backend_failure_is_counted(make_proxy: MakeProxy, unused_port: int) -> None:
    proxy = await make_proxy(("127.0.0.1", unused_port))
    reader, writer = await asyncio.open_connection(*proxy.address)
    assert await read_until_eof(reader) == b""
    await close(writer)
    await wait_for_active(proxy, 0)

    snap = proxy.stats()
    assert snap.count(Outcome.BACKEND_FAILED) == 1
    assert snap.failed == 1
    assert (snap.bytes_to_backend, snap.bytes_to_client) == (0, 0)


async def test_idle_timeout_keeps_the_traffic_counts(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address, idle_timeout=0.3)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"ab")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(2) == b"ab"
    assert await read_until_eof(reader) == b""  # the proxy gave up on us
    await close(writer)
    await wait_for_active(proxy, 0)

    snap = proxy.stats()
    assert snap.count(Outcome.IDLE_TIMEOUT) == 1
    assert snap.failed == 0  # an idle timeout is policy, not a failure
    assert (snap.bytes_to_backend, snap.bytes_to_client) == (2, 2)


async def test_client_reset_is_recorded_as_reset(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"hi")
    async with asyncio.timeout(TIMEOUT):
        await reader.readexactly(2)

    # SO_LINGER with a zero timeout makes close() send RST instead of FIN.
    sock = writer.get_extra_info("socket")
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()
    await wait_for_active(proxy, 0)

    snap = proxy.stats()
    assert snap.count(Outcome.RESET) == 1
    assert snap.failed == 1
    assert (snap.bytes_to_backend, snap.bytes_to_client) == (2, 2)


async def test_cancelled_connection_keeps_its_counts(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"x")
    async with asyncio.timeout(TIMEOUT):
        await reader.readexactly(1)

    async with asyncio.timeout(TIMEOUT):
        await proxy.shutdown(grace=0.2)  # the client never leaves, so it is cancelled

    snap = proxy.stats()
    assert snap.count(Outcome.CANCELLED) == 1
    assert snap.active == 0
    assert (snap.bytes_to_backend, snap.bytes_to_client) == (1, 1)
    await close(writer)


async def test_rejected_clients_are_counted_but_never_active(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address, max_connections=1)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"x")
    async with asyncio.timeout(TIMEOUT):
        await reader.readexactly(1)  # proves the first client is registered

    reader2, writer2 = await asyncio.open_connection(*proxy.address)
    assert await read_until_eof(reader2) == b""  # turned away immediately
    await close(writer2)

    snap = proxy.stats()
    assert snap.rejected == 1
    assert snap.active == 1
    assert snap.finished == 0  # the rejected client never became a connection

    await close(writer)
    await wait_for_active(proxy, 0)


async def test_log_lines_describe_connections_but_never_contain_payload(
    make_proxy: MakeProxy, echo_server: EchoServer, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="tcp_proxy")  # the chattiest level
    proxy = await make_proxy(echo_server.address)
    secret = b"hunter2-super-secret"

    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(secret)
    writer.write_eof()
    assert await read_until_eof(reader) == secret
    await close(writer)
    await wait_for_active(proxy, 0)

    assert "hunter2" not in caplog.text
    assert "outcome=completed" in caplog.text
    assert f"to_backend={len(secret)}" in caplog.text
    assert f"to_client={len(secret)}" in caplog.text



@pytest.mark.skipif(sys.platform == "win32", reason="needs Unix signal handling")
async def test_serve_logs_periodic_and_final_statistics(
    echo_server: EchoServer, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="tcp_proxy")
    proxy = Proxy("127.0.0.1", 0, *echo_server.address)
    task = asyncio.create_task(serve(proxy, shutdown_grace=1, stats_interval=0.1))

    async with asyncio.timeout(TIMEOUT):
        while "statistics:" not in caplog.text:  # the periodic report appeared
            await asyncio.sleep(0.05)
    assert "final statistics" not in caplog.text  # that one waits for shutdown

    os.kill(os.getpid(), signal.SIGTERM)
    async with asyncio.timeout(TIMEOUT):
        await task
    assert "final statistics: " in caplog.text