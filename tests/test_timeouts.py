import asyncio
import time
from collections.abc import Awaitable, Callable

from tcp_proxy.async_proxy import Proxy
from tests.conftest import EchoServer
from tests.helpers import TIMEOUT, close, read_until_eof, wait_for_active

MakeProxy = Callable[..., Awaitable[Proxy]]


async def test_silent_connection_is_closed_after_idle_timeout(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address, idle_timeout=0.3)
    reader, writer = await asyncio.open_connection(*proxy.address)

    started = time.monotonic()
    assert await read_until_eof(reader) == b""  # the proxy hung up on us
    assert 0.25 <= time.monotonic() - started < 3

    await close(writer)
    await wait_for_active(proxy, 0)


async def test_traffic_resets_the_idle_timer(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address, idle_timeout=0.6)
    reader, writer = await asyncio.open_connection(*proxy.address)

    started = time.monotonic()
    for _ in range(6):  # 1.2s of sparse traffic: twice the idle timeout
        await asyncio.sleep(0.2)
        writer.write(b"x")
        async with asyncio.timeout(TIMEOUT):
            assert await reader.readexactly(1) == b"x"
    assert time.monotonic() - started > 1.0
    assert proxy.active_connections == 1  # still alive

    assert await read_until_eof(reader) == b""  # silence finally closes it
    await close(writer)
    await wait_for_active(proxy, 0)


async def test_half_closed_connection_also_times_out(make_proxy: MakeProxy) -> None:
    release = asyncio.Event()
    backend_saw_eof = asyncio.Event()

    async def silent_backend(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await reader.read()  # returns once the proxy forwards the client's EOF
        backend_saw_eof.set()
        await release.wait()  # then say nothing and keep the connection open
        writer.close()

    backend = await asyncio.start_server(silent_backend, "127.0.0.1", 0)
    try:
        proxy = await make_proxy(backend.sockets[0].getsockname()[:2], idle_timeout=0.3)
        reader, writer = await asyncio.open_connection(*proxy.address)
        writer.write(b"query")
        writer.write_eof()  # half-close: we're done sending, still listening

        async with asyncio.timeout(TIMEOUT):
            await backend_saw_eof.wait()
            # The backend never answers and never closes, so only the idle
            # timeout can end this connection.
            assert await read_until_eof(reader) == b""
        assert not release.is_set()
        await close(writer)
        await wait_for_active(proxy, 0)
    finally:
        release.set()
        backend.close()