"""Asynchronous proxy: many clients served concurrently on a single thread."""

from __future__ import annotations
import signal
import asyncio
import contextlib
import logging
import time
from collections.abc import Callable

from tcp_proxy.backend import (
    DEFAULT_CONNECT_TIMEOUT,
    BackendConnectError,
    describe_connect_error,
)
from tcp_proxy.forwarding import CHUNK_SIZE, RelayResult


# Longest we wait for a graceful close to flush before aborting the socket.
CLOSE_TIMEOUT = 5.0
DEFAULT_IDLE_TIMEOUT = 300.0

DEFAULT_MAX_CONNECTIONS = 256  # about 512 descriptors, safely under a 1024 ulimit

DEFAULT_SHUTDOWN_GRACE = 10.0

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


async def close_writers(*writers: asyncio.StreamWriter) -> None:
    """Close streams, waiting at most CLOSE_TIMEOUT each before aborting."""
    for writer in writers:
        writer.close()  # flushes pending bytes first, then closes the socket
    for writer in writers:
        try:
            async with asyncio.timeout(CLOSE_TIMEOUT):
                await writer.wait_closed()
        except TimeoutError:  # the peer never reads what we have buffered
            writer.transport.abort()
        except OSError:  # already reset by the peer
            pass


async def pump(
    src: asyncio.StreamReader,
    dst: asyncio.StreamWriter,
    label: str,
    abort: Callable[[], None],
    touch: Callable[[], None],
) -> int:
    """Copy bytes from ``src`` to ``dst`` until EOF or error.

    EOF is passed on as a half-close, so the opposite direction keeps working.
    On error ``abort`` tears down both connections, which also wakes the task
    pumping the other way. ``touch`` records activity for the idle timeout.
    Returns the number of bytes forwarded.
    """
    total = 0
    try:
        while chunk := await src.read(CHUNK_SIZE):  # b"" means EOF
            touch()
            dst.write(chunk)  # queues the bytes; never blocks
            await dst.drain()  # suspends here if dst is slow: backpressure
            touch()  # a slow but progressing receiver is not idle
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
    idle_timeout: float | None = None,
) -> RelayResult:
    """Forward both directions until both have finished.

    Raises ``TimeoutError`` if no bytes move in either direction for
    ``idle_timeout`` seconds (``None`` disables the timeout).
    """
    loop = asyncio.get_running_loop()

    def abort() -> None:
        # abort() drops unsent data and closes immediately; the reader on each
        # transport then sees EOF, so the other pump wakes up and finishes.
        client_writer.transport.abort()
        backend_writer.transport.abort()

    async with asyncio.timeout(idle_timeout) as deadline:

        def touch() -> None:
            # Push the deadline back. Once it has fired, the state can no
            # longer change, so skip the call.
            if idle_timeout is not None and not deadline.expired():
                deadline.reschedule(loop.time() + idle_timeout)

        async with asyncio.TaskGroup() as group:
            upstream = group.create_task(
                pump(client_reader, backend_writer, "client->backend", abort, touch)
            )
            downstream = group.create_task(
                pump(backend_reader, client_writer, "backend->client", abort, touch)
            )
    return RelayResult(a_to_b=upstream.result(), b_to_a=downstream.result())

async def handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    backend_host: str,
    backend_port: int,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
    idle_timeout: float | None = DEFAULT_IDLE_TIMEOUT,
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
        try:
            result = await relay(
                reader, writer, backend_reader, backend_writer, idle_timeout
            )
        except TimeoutError:
            logger.info("client %s idle for %ss, closing", client, idle_timeout)
            return
        logger.info(
            "client %s finished in %.2fs: %d bytes to backend, %d bytes to client",
            client,
            time.monotonic() - started,
            result.a_to_b,
            result.b_to_a,
        )
    finally:
        # Runs on success, failure, and cancellation alike.
        streams = [w for w in (backend_writer, writer) if w is not None]
        await close_writers(*streams)

class Proxy:
    """A TCP reverse proxy: accepts clients and relays each one to the backend."""

    def __init__(
        self,
        host: str,
        port: int,
        backend_host: str,
        backend_port: int,
        *,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        idle_timeout: float | None = DEFAULT_IDLE_TIMEOUT,
        max_connections: int = DEFAULT_MAX_CONNECTIONS,
        backlog: int = 128,
    ) -> None:
        self._host = host
        self._port = port
        self._backend_host = backend_host
        self._backend_port = backend_port
        self._connect_timeout = connect_timeout
        self._idle_timeout = idle_timeout
        self._backlog = backlog
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[object]] = set()  # one per active connection
        self._max_connections = max_connections
        self._closing = False

    async def start(self) -> None:
        """Bind, listen, and start accepting clients."""
        if self._server is not None:
            raise RuntimeError("proxy already started")
        self._server = await asyncio.start_server(
            self._on_client, self._host, self._port, backlog=self._backlog
        )
        host, port = self.address
        logger.info("listening on %s:%d", host, port)

    @property
    def address(self) -> tuple[str, int]:
        """The bound address (useful when port 0 was requested)."""
        host, port = self._require_server().sockets[0].getsockname()[:2]
        return host, port

    @property
    def active_connections(self) -> int:
        return len(self._tasks)

    async def serve_forever(self) -> None:
        await self._require_server().serve_forever()

    async def shutdown(self, grace: float = DEFAULT_SHUTDOWN_GRACE) -> None:
        """Stop accepting, give active connections ``grace`` seconds, cancel the rest."""
        if self._server is None:
            return
        self._closing = True
        self._server.close()  # closes the listening socket: new connects are refused

        active = set(self._tasks)
        if active:
            logger.info(
                "shutting down: waiting up to %.0fs for %d connection(s)", grace, len(active)
            )
            _, pending = await asyncio.wait(active, timeout=grace)
            if pending:
                logger.warning("grace period over: cancelling %d connection(s)", len(pending))
                for task in pending:
                    task.cancel()  # each handler's finally block closes its sockets
                await asyncio.gather(*pending, return_exceptions=True)

        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(CLOSE_TIMEOUT):
                await self._server.wait_closed()
        logger.info("shutdown complete")

    async def _on_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        client = _format_addr(writer.get_extra_info("peername"))
        if self._closing or len(self._tasks) >= self._max_connections:
            reason = "shutting down" if self._closing else "connection limit reached"
            logger.warning("rejecting %s: %s", client, reason)
            await close_writers(writer)
            return

        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        try:
            await handle_client(
                reader,
                writer,
                self._backend_host,
                self._backend_port,
                self._connect_timeout,
                self._idle_timeout,
            )
        except Exception:  # a bug while serving one client must not affect others
            logger.exception("unexpected error while serving %s", client)
        finally:
            self._tasks.discard(task)
    def _require_server(self) -> asyncio.Server:
        if self._server is None:
            raise RuntimeError("proxy not started")
        return self._server

async def serve(proxy: Proxy, shutdown_grace: float = DEFAULT_SHUTDOWN_GRACE) -> None:
    """Run the proxy until SIGINT or SIGTERM, then shut it down gracefully (Unix)."""
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    signals = (signal.SIGINT, signal.SIGTERM)
    for sig in signals:
        # Turns the OS signal into an ordinary callback on the event loop.
        loop.add_signal_handler(sig, stop.set)
    try:
        await proxy.start()
        await stop.wait()
        logger.info("stop signal received")
    finally:
        for sig in signals:
            loop.remove_signal_handler(sig)
        await proxy.shutdown(shutdown_grace)