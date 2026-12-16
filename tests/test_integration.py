"""End-to-end data tests: real sockets, real proxy, real echo backend."""

import asyncio
import hashlib
import os
from collections.abc import Awaitable, Callable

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


async def test_connecting_and_hanging_up_without_data(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    _, writer = await asyncio.open_connection(*proxy.address)
    await close(writer)
    # No round trip happened, so wait for the proxy to have finished the
    # connection rather than for "zero active", which could pass too early.
    await wait_until(lambda: proxy.stats().finished == 1)

    snap = proxy.stats()
    assert snap.count(Outcome.COMPLETED) == 1
    assert (snap.bytes_to_backend, snap.bytes_to_client) == (0, 0)


async def test_empty_writes_are_harmless(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(*proxy.address)
    writer.write(b"")  # sends nothing; must not be mistaken for EOF
    writer.write(b"x")
    writer.write(b"")
    async with asyncio.timeout(TIMEOUT):
        assert await reader.readexactly(1) == b"x"
    await close(writer)
    await wait_for_active(proxy, 0)
    assert proxy.stats().count(Outcome.COMPLETED) == 1


async def test_both_sides_talk_at_the_same_time(make_proxy: MakeProxy) -> None:
    to_backend = os.urandom(1_500_000)
    to_client = os.urandom(1_500_000)
    backend_heard: list[bytes] = []
    backend_done = asyncio.Event()

    async def backend(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        async def talk() -> None:
            writer.write(to_client)
            await writer.drain()
            writer.write_eof()

        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(talk())
                heard = group.create_task(reader.read())  # until the client's EOF
            backend_heard.append(heard.result())
        finally:
            writer.close()
            backend_done.set()

    server = await asyncio.start_server(backend, "127.0.0.1", 0)
    try:
        proxy = await make_proxy(server.sockets[0].getsockname()[:2])
        reader, writer = await asyncio.open_connection(*proxy.address)

        async def talk() -> None:
            writer.write(to_backend)
            await writer.drain()
            writer.write_eof()

        # Both ends send megabytes at once and neither waits for the other.
        # A proxy that handled one direction at a time would deadlock here.
        async with asyncio.timeout(TIMEOUT * 3):
            async with asyncio.TaskGroup() as group:
                group.create_task(talk())
                heard = group.create_task(reader.read())
            await backend_done.wait()

        assert heard.result() == to_client
        assert backend_heard == [to_backend]
        await close(writer)
        await wait_for_active(proxy, 0)
        snap = proxy.stats()
        assert (snap.bytes_to_backend, snap.bytes_to_client) == (1_500_000, 1_500_000)
    finally:
        server.close()


async def test_slow_sender_trickling_single_bytes(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(*proxy.address)
    payload = bytes(range(100))
    for byte in payload:
        writer.write(bytes([byte]))
        await writer.drain()
        await asyncio.sleep(0.002)  # the stream arrives as many tiny segments
    writer.write_eof()
    assert await read_until_eof(reader) == payload  # boundaries differ, bytes do not
    await close(writer)
    await wait_for_active(proxy, 0)


async def test_large_transfer_integrity(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    proxy = await make_proxy(echo_server.address)
    reader, writer = await asyncio.open_connection(*proxy.address)
    pieces, piece_size = 32, 1024 * 1024
    sent = hashlib.sha256()
    received = hashlib.sha256()
    received_bytes = 0

    async def send() -> None:
        for _ in range(pieces):
            piece = os.urandom(piece_size)  # different data each time: order matters
            sent.update(piece)
            writer.write(piece)
            await writer.drain()
        writer.write_eof()

    async def receive() -> None:
        nonlocal received_bytes
        while chunk := await reader.read(65536):
            received.update(chunk)
            received_bytes += len(chunk)

    async with asyncio.timeout(60):
        async with asyncio.TaskGroup() as group:  # concurrent, or the buffers fill
            group.create_task(send())
            group.create_task(receive())

    assert received_bytes == pieces * piece_size
    assert received.hexdigest() == sent.hexdigest()
    await close(writer)
    await wait_for_active(proxy, 0)


async def test_many_clients_across_two_backends(
    make_proxy: MakeProxy, echo_server: EchoServer
) -> None:
    second = EchoServer()
    try:
        proxy = await make_proxy(echo_server.address, extra_backends=[second.address])

        async def one_client(i: int) -> None:
            payload = f"client-{i:03d}|".encode() * 5000  # distinct per client
            reader, writer = await asyncio.open_connection(*proxy.address)
            writer.write(payload)
            writer.write_eof()
            assert await read_until_eof(reader) == payload  # no cross-talk
            await close(writer)

        await asyncio.gather(*(one_client(i) for i in range(100)))
        await wait_for_active(proxy, 0)

        snap = proxy.stats()
        assert snap.finished == 100
        assert snap.failed == 0
        assert snap.rejected == 0
    finally:
        second.close()