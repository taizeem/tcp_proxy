import asyncio
import socket
import struct
from collections.abc import Awaitable, Callable

import os
import signal
import sys

import pytest

from tcp_proxy.async_proxy import Proxy, serve

from tcp_proxy.async_proxy import Proxy
from tests.conftest import EchoServer
from tests.helpers import TIMEOUT, close, wait_for_active, read_until_eof

MakeProxy = Callable[..., Awaitable[Proxy]]


async def test_active_connections_are_counted(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    assert proxy.active_connections == 0

    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"x")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(1) == b"x"
    assert proxy.active_connections == 1

    await close(writer)
    await wait_for_active(proxy, 0)


async def test_client_reset_tears_down_the_connection(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"hi")
    async with asyncio.timeout(TIMEOUT):
        await reader.readexactly(2)

    # SO_LINGER with a zero timeout makes close() send RST instead of FIN,
    # which is how a crashed or forcibly killed client looks to the proxy.
    sock = writer.get_extra_info("socket")
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()

    await wait_for_active(proxy, 0)  # both sockets were released, no leak

async def test_connections_over_the_limit_are_rejected(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address, max_connections=2)

    accepted: list[asyncio.StreamWriter] = []
    for _ in range(2):
        reader, writer = await asyncio.open_connection(*proxy.address)
        writer.write(b"x")
        async with asyncio.timeout(TIMEOUT):
            assert await reader.readexactly(1) == b"x"  # proves it is registered
        accepted.append(writer)
    assert proxy.active_connections == 2

    # The kernel completes this handshake, then the proxy hangs up at once.
    reader, writer = await asyncio.open_connection(*proxy.address)
    assert await read_until_eof(reader) == b""
    await close(writer)
    assert proxy.active_connections == 2  # the rejected client was never counted

    # Freeing a slot lets the next client in.
    await close(accepted[0])
    await wait_for_active(proxy, 1)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"y")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(1) == b"y"

    await close(writer)
    await close(accepted[1])
    await wait_for_active(proxy, 0)


async def test_shutdown_waits_for_active_connections_to_finish(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    host, port = proxy.address
    reader, writer = await asyncio.open_connection(host, port)
    writer.write(b"a")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(1) == b"a"

    stopping = asyncio.create_task(proxy.shutdown(grace=5))
    await asyncio.sleep(0.1)  # let shutdown close the listening socket
    assert not stopping.done()  # it is waiting for our connection

    with pytest.raises(ConnectionRefusedError):  # no new clients are accepted
        await asyncio.open_connection(host, port)

    writer.write(b"b")  # the existing connection keeps working
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(1) == b"b"

    await close(writer)  # finishing the connection lets shutdown complete
    async with asyncio.timeout(TIMEOUT):
        await stopping
    assert proxy.active_connections == 0


async def test_shutdown_cancels_connections_after_the_grace_period(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"x")
    async with asyncio.timeout(TIMEOUT):
        await reader.readexactly(1)

    async with asyncio.timeout(TIMEOUT):
        await proxy.shutdown(grace=0.2)  # the client never leaves, so we cancel it

    assert proxy.active_connections == 0
    assert await read_until_eof(reader) == b""  # and its sockets were closed
    await close(writer)


@pytest.mark.skipif(sys.platform == "win32", reason="needs Unix signal handling")
async def test_serve_shuts_down_on_sigterm(echo_server: EchoServer) -> None:
    proxy = Proxy("127.0.0.1", 0, *echo_server.address)
    task = asyncio.create_task(serve(proxy, shutdown_grace=1))
    async with asyncio.timeout(TIMEOUT):
        while True:  # wait for start(); the signal handlers are installed before it
            try:
                host, port = proxy.address
                break
            except RuntimeError:
                await asyncio.sleep(0.01)

    os.kill(os.getpid(), signal.SIGTERM)  # what `docker stop` or systemd sends
    async with asyncio.timeout(TIMEOUT):
        await task

    with pytest.raises(ConnectionRefusedError):
        await asyncio.open_connection(host, port)