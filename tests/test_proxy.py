import asyncio
import socket
import struct
from collections.abc import Awaitable, Callable

from tcp_proxy.async_proxy import Proxy
from tests.conftest import EchoServer
from tests.helpers import TIMEOUT, close, wait_for_active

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