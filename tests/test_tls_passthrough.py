import asyncio
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable

import pytest
import trustme

from tcp_proxy.async_proxy import Proxy
from tests.helpers import TIMEOUT, close, wait_for_active

MakeProxy = Callable[..., Awaitable[Proxy]]
Address = tuple[str, int]


@pytest.fixture(scope="module")
def ca() -> trustme.CA:
    return trustme.CA()


@pytest.fixture
def client_context(ca: trustme.CA) -> ssl.SSLContext:
    context = ssl.create_default_context()
    ca.configure_trust(context)  # this client trusts only our test CA
    return context


@pytest.fixture
async def tls_echo(ca: trustme.CA) -> AsyncIterator[Address]:
    """A TLS echo server. The certificate and key exist only here, not in the proxy."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ca.issue_cert("localhost", "127.0.0.1").configure_cert(context)

    async def echo(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        except OSError:  # includes ssl.SSLError
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(echo, "127.0.0.1", 0, ssl=context)
    host, port = server.sockets[0].getsockname()[:2]
    yield host, port
    server.close()


async def test_tls_session_passes_through_end_to_end(
    make_proxy: MakeProxy, tls_echo: Address, client_context: ssl.SSLContext
) -> None:
    proxy = await make_proxy(tls_echo)

    # The proxy has no certificate. If this handshake verifies, the certificate
    # the client checked can only have come from the backend.
    reader, writer = await asyncio.open_connection(
        *proxy.address, ssl=client_context, server_hostname="localhost"
    )
    cert = writer.get_extra_info("peercert")
    assert ("DNS", "localhost") in cert["subjectAltName"]

    secret = b"correct horse battery staple"
    writer.write(secret)
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(len(secret)) == secret
    await close(writer)
    await wait_for_active(proxy, 0)

    snap = proxy.stats()
    # The proxy forwarded ciphertext: handshake messages, record headers and
    # authentication tags make the wire traffic larger than the payload.
    assert snap.bytes_to_backend > len(secret)
    assert snap.bytes_to_client > len(secret)


async def test_proxy_forwards_the_raw_client_hello(
    make_proxy: MakeProxy, client_context: ssl.SSLContext
) -> None:
    received = bytearray()
    got_hello = asyncio.Event()

    async def recorder(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        received.extend(await reader.read(65536))  # the first bytes of the TLS handshake
        got_hello.set()
        try:
            await reader.read()  # stay silent until the client gives up
        except OSError:
            pass
        writer.close()

    server = await asyncio.start_server(recorder, "127.0.0.1", 0)
    try:
        proxy = await make_proxy(server.sockets[0].getsockname()[:2])
        client = asyncio.create_task(
            asyncio.open_connection(
                *proxy.address, ssl=client_context, server_hostname="localhost"
            )
        )
        async with asyncio.timeout(TIMEOUT):
            await got_hello.wait()
        client.cancel()
        await asyncio.gather(client, return_exceptions=True)
    finally:
        server.close()

    assert received[0] == 0x16  # TLS record type: handshake
    assert received[1] == 0x03  # TLS record version, major byte
    assert b"localhost" in bytes(received)  # SNI travels in the clear