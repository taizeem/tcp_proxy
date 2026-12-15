"""Asynchronous proxy: many clients served concurrently on a single thread."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import time
from collections.abc import Callable

from tcp_proxy.backend import (
    DEFAULT_CONNECT_TIMEOUT,
    BackendConnectError,
    describe_connect_error,
)
from tcp_proxy.forwarding import CHUNK_SIZE, RelayResult

logger = logging.getLogger(__name__)

Streams = tuple[asyncio.StreamReader, asyncio.StreamWriter]


def _format_addr(addr: object) -> str:
    if isinstance(addr, tuple) and len(addr) >= 2:
        return f"{addr[0]}:{addr[1]}"
    return "<unknown>"


async def open_backend(
    host: str, port: int, timeout: float = DEFAULT_CONNECT_TIMEOUT
) -> Streams:
    """Resolve and connect to the backend within ``timeout`` seconds in total."""
    try:
        async with asyncio.timeout(timeout):  # one deadline: DNS + all attempts
            return await asyncio.open_connection(host, port)
    except OSError as exc:  # gaierror, TimeoutError, refused, unreachable...
        raise BackendConnectError(
            host, port, describe_connect_error(exc, timeout)
        ) from exc


async def close_writer(writer: asyncio.StreamWriter) -> None:
    """Close a stream and wait until its socket is really closed."""
    writer.close()  # flushes pending bytes first, then closes the socket
    with contextlib.suppress(OSError):  # the peer may already have reset it
        await writer.wait_closed()


async def pump(
    src: asyncio.StreamReader,
    dst: asyncio.StreamWriter,
    label: str,
    abort: Callable[[], None],
) -> int:
    """Copy bytes from ``src`` to ``dst`` until EOF or error.

    EOF is passed on as a half-close, so the opposite direction keeps working.
    On error ``abort`` tears down both connections, which also wakes the task
    pumping the other way. Returns the number of bytes forwarded.
    """
    total = 0
    try:
        while chunk := await src.read(CHUNK_SIZE):  # b"" means EOF
            dst.write(chunk)  # queues the bytes; never blocks
            await dst.drain()  # suspends here if dst is slow: backpressure
            total += len(chunk)
        logger.debug("%s: EOF after %d bytes", label, total)
        if dst.can_write_eof() and not dst.transport.is_closing():
            dst.write_eof()  # shutdown(SHUT_WR) once buffered data is flushed
    except OSError as exc:
        logger.debug("%s: aborted after %d bytes: %s", label, total, exc)
        abort()
    return total


async def relay(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
    backend_reader: asyncio.StreamReader,
    backend_writer: asyncio.StreamWriter,
) -> RelayResult:
    """Forward both directions concurrently until both have finished."""

    def abort() -> None:
        # abort() drops unsent data and closes immediately; the reader on each
        # transport then sees EOF, so the other pump wakes up and finishes.
        client_writer.transport.abort()
        backend_writer.transport.abort()

    async with asyncio.TaskGroup() as group:
        upstream = group.create_task(
            pump(client_reader, backend_writer, "client->backend", abort)
        )
        downstream = group.create_task(
            pump(backend_reader, client_writer, "backend->client", abort)
        )
    # Leaving the block means both tasks are done.
    return RelayResult(a_to_b=upstream.result(), b_to_a=downstream.result())


async def handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    backend_host: str,
    backend_port: int,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
) -> None:
    """Serve one client: connect to the backend and relay until both sides finish."""
    client = _format_addr(writer.get_extra_info("peername"))
    backend_writer: asyncio.StreamWriter | None = None
    try:
        try:
            backend_reader, backend_writer = await open_backend(
                backend_host, backend_port, connect_timeout
            )
        except BackendConnectError as exc:
            logger.error("client %s: %s", client, exc)
            return  # the finally block closes the client: it sees EOF

        logger.info(
            "client %s -> proxy | proxy %s -> backend %s",
            client,
            _format_addr(backend_writer.get_extra_info("sockname")),
            _format_addr(backend_writer.get_extra_info("peername")),
        )
        started = time.monotonic()
        result = await relay(reader, writer, backend_reader, backend_writer)
        logger.info(
            "client %s finished in %.2fs: %d bytes to backend, %d bytes to client",
            client,
            time.monotonic() - started,
            result.a_to_b,
            result.b_to_a,
        )
    finally:
        # Runs on success, failure, and cancellation alike.
        if backend_writer is not None:
            await close_writer(backend_writer)
        await close_writer(writer)


async def start_proxy(
    host: str,
    port: int,
    backend_host: str,
    backend_port: int,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
    backlog: int = 128,
) -> asyncio.Server:
    """Bind, listen, and start accepting clients. Returns the running server."""
    handler = functools.partial(
        handle_client,
        backend_host=backend_host,
        backend_port=backend_port,
        connect_timeout=connect_timeout,
    )
    server = await asyncio.start_server(handler, host, port, backlog=backlog)
    for sock in server.sockets:
        bound_host, bound_port = sock.getsockname()[:2]
        logger.info("listening on %s:%d", bound_host, bound_port)
    return server


async def run_forever(server: asyncio.Server) -> None:
    """Serve until cancelled, then stop listening."""
    try:
        await server.serve_forever()
    finally:
        server.close()