import asyncio
import contextlib

from tcp_proxy.async_proxy import Proxy

TIMEOUT = 10  # a failing test should fail, not hang


async def read_until_eof(reader: asyncio.StreamReader) -> bytes:
    async with asyncio.timeout(TIMEOUT):
        return await reader.read()  # no size given: read until EOF


async def close(writer: asyncio.StreamWriter) -> None:
    writer.close()
    with contextlib.suppress(OSError):
        await writer.wait_closed()


async def wait_for_active(proxy: Proxy, count: int) -> None:
    """Wait until the proxy reports exactly ``count`` active connections."""
    async with asyncio.timeout(TIMEOUT):
        while proxy.active_connections != count:
            await asyncio.sleep(0.01)