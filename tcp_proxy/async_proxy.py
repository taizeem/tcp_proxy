"""Asynchronous proxy: many clients served concurrently on a single thread."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
from collections.abc import Callable, Sequence

from tcp_proxy.backend import (
    DEFAULT_CONNECT_TIMEOUT,
    BackendConnectError,
    describe_connect_error,
)
from tcp_proxy.forwarding import CHUNK_SIZE
from tcp_proxy.pool import DEFAULT_BACKEND_COOLDOWN, Backend, BackendPool
from tcp_proxy.stats import (
    FAILURE_OUTCOMES,
    ConnectionStats,
    Outcome,
    ProxyStats,
    StatsSnapshot,
)

logger = logging.getLogger(__name__)

Streams = tuple[asyncio.StreamReader, asyncio.StreamWriter]

# Longest we wait for a graceful close to flush before aborting the socket.
CLOSE_TIMEOUT = 5.0
DEFAULT_IDLE_TIMEOUT = 300.0
DEFAULT_MAX_CONNECTIONS = 256  # about 512 descriptors, safely under a 1024 ulimit
DEFAULT_SHUTDOWN_GRACE = 10.0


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


async def connect_via_pool(pool: BackendPool, timeout: float) -> Streams:
    """Connect to the first of the pool's candidates that accepts us.

    Every failure is reported to the pool so later clients skip that backend.
    Raises the last ``BackendConnectError`` if every candidate fails. Failover
    only exists here, at connect time: once bytes flow, a broken connection
    cannot be replayed elsewhere.
    """
    last_error: BackendConnectError | None = None
    for backend in pool.candidates():
        try:
            streams = await open_backend(backend.host, backend.port, timeout)
        except BackendConnectError as exc:
            pool.report_failure(backend)
            logger.debug("backend %s failed, trying the next one: %s", backend, exc.reason)
            last_error = exc
            continue
        pool.report_success(backend)
        return streams
    assert last_error is not None  # candidates() is never empty
    raise last_error

async def check_backend(backend: Backend, timeout: float) -> bool:
    """Probe a backend with a plain TCP connect. True if it accepted the connection."""
    try:
        _, writer = await open_backend(backend.host, backend.port, timeout)
    except BackendConnectError:
        return False
    await close_writers(writer)
    return True


async def run_health_checks(pool: BackendPool, interval: float, timeout: float) -> None:
    """Probe every backend (healthy or not) each ``interval`` seconds until cancelled."""
    while True:
        try:
            results = await asyncio.gather(
                *(check_backend(backend, timeout) for backend in pool.backends)
            )
        except Exception:  # a dead checker would silently stop noticing failures
            logger.exception("health check cycle failed")
        else:
            for backend, ok in zip(pool.backends, results, strict=True):
                if ok:
                    pool.report_success(backend)
                else:
                    pool.report_failure(backend)
        await asyncio.sleep(interval)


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
    on_bytes: Callable[[int], None],
) -> None:
    """Copy bytes from ``src`` to ``dst`` until EOF or error.

    EOF is passed on as a half-close, so the opposite direction keeps working.
    On error ``abort`` tears down both connections, which also wakes the task
    pumping the other way. ``touch`` records activity for the idle timeout, and
    ``on_bytes`` reports each chunk that was handed to ``dst``.
    """
    total = 0
    try:
        while chunk := await src.read(CHUNK_SIZE):  # b"" means EOF
            touch()
            dst.write(chunk)  # queues the bytes; never blocks
            await dst.drain()  # suspends here if dst is slow: backpressure
            touch()  # a slow but progressing receiver is not idle
            on_bytes(len(chunk))
            total += len(chunk)
        logger.debug("%s: EOF after %d bytes", label, total)
        if dst.can_write_eof() and not dst.transport.is_closing():
            dst.write_eof()  # shutdown(SHUT_WR) once buffered data is flushed
    except OSError as exc:
        logger.debug("%s: aborted after %d bytes: %s", label, total, exc)
        abort()


async def relay(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
    backend_reader: asyncio.StreamReader,
    backend_writer: asyncio.StreamWriter,
    conn: ConnectionStats,
    idle_timeout: float | None = None,
) -> None:
    """Forward both directions until both have finished.

    Byte counts are added to ``conn`` as data moves, so they survive an idle
    timeout or a cancellation. Raises ``TimeoutError`` if no bytes move in
    either direction for ``idle_timeout`` seconds (``None`` disables it).
    """
    loop = asyncio.get_running_loop()

    def abort() -> None:
        # abort() drops unsent data and closes immediately; the reader on each
        # transport then sees EOF, so the other pump wakes up and finishes.
        conn.aborted = True
        client_writer.transport.abort()
        backend_writer.transport.abort()

    def count_to_backend(n: int) -> None:
        conn.to_backend += n

    def count_to_client(n: int) -> None:
        conn.to_client += n

    async with asyncio.timeout(idle_timeout) as deadline:

        def touch() -> None:
            # Push the deadline back. Once it has fired, the state can no
            # longer change, so skip the call.
            if idle_timeout is not None and not deadline.expired():
                deadline.reschedule(loop.time() + idle_timeout)

        async with asyncio.TaskGroup() as group:
            group.create_task(
                pump(
                    client_reader,
                    backend_writer,
                    "client->backend",
                    abort,
                    touch,
                    count_to_backend,
                )
            )
            group.create_task(
                pump(
                    backend_reader,
                    client_writer,
                    "backend->client",
                    abort,
                    touch,
                    count_to_client,
                )
            )


async def handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    pool: BackendPool,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
    idle_timeout: float | None = DEFAULT_IDLE_TIMEOUT,
    conn: ConnectionStats | None = None,
) -> None:
    """Serve one client: connect to a backend and relay until both sides finish.

    Progress and the final outcome are recorded in ``conn``.
    """
    if conn is None:
        conn = ConnectionStats(client=_format_addr(writer.get_extra_info("peername")))
    backend_writer: asyncio.StreamWriter | None = None
    try:
        try:
            backend_reader, backend_writer = await connect_via_pool(pool, connect_timeout)
        except BackendConnectError as exc:
            conn.outcome = Outcome.BACKEND_FAILED
            logger.error("client %s: %s", conn.client, exc)
            return  # the finally block closes the client: it sees EOF

        conn.via = _format_addr(backend_writer.get_extra_info("sockname"))
        conn.backend = _format_addr(backend_writer.get_extra_info("peername"))
        logger.info(
            "connected client=%s via=%s backend=%s", conn.client, conn.via, conn.backend
        )
        try:
            await relay(
                reader, writer, backend_reader, backend_writer, conn, idle_timeout
            )
        except TimeoutError:
            conn.outcome = Outcome.IDLE_TIMEOUT
            logger.info("client %s idle for %ss, closing", conn.client, idle_timeout)
        else:
            conn.outcome = Outcome.RESET if conn.aborted else Outcome.COMPLETED
    except asyncio.CancelledError:
        conn.outcome = Outcome.CANCELLED
        raise  # cancellation must always propagate
    finally:
        # Runs on success, failure, and cancellation alike.
        conn.finish()  # the duration excludes the time spent closing
        streams = [w for w in (backend_writer, writer) if w is not None]
        await close_writers(*streams)


def _log_closed(conn: ConnectionStats, active: int) -> None:
    """One summary line per connection: metadata only, never payload."""
    level = logging.WARNING if conn.outcome in FAILURE_OUTCOMES else logging.INFO
    logger.log(
        level,
        "closed client=%s backend=%s outcome=%s duration=%.2fs "
        "to_backend=%d to_client=%d active=%d",
        conn.client,
        conn.backend or "-",
        conn.outcome.value,
        conn.duration or 0.0,
        conn.to_backend,
        conn.to_client,
        active,
    )


class Proxy:
    """A TCP reverse proxy: accepts clients and relays each one to a backend."""

    def __init__(
        self,
        host: str,
        port: int,
        backend_host: str,
        backend_port: int,
        *,
        extra_backends: Sequence[tuple[str, int]] = (),
        backend_cooldown: float = DEFAULT_BACKEND_COOLDOWN,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        idle_timeout: float | None = DEFAULT_IDLE_TIMEOUT,
        max_connections: int = DEFAULT_MAX_CONNECTIONS,
        backlog: int = 128,
    ) -> None:
        self._host = host
        self._port = port
        self._pool = BackendPool(
            [(backend_host, backend_port), *extra_backends], cooldown=backend_cooldown
        )
        self._connect_timeout = connect_timeout
        self._idle_timeout = idle_timeout
        self._max_connections = max_connections
        self._backlog = backlog
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[object]] = set()  # one per active connection
        self._closing = False  # set once shutdown() begins
        self._stats = ProxyStats()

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
    def pool(self) -> BackendPool:
        return self._pool

    @property
    def active_connections(self) -> int:
        return len(self._tasks)

    def stats(self) -> StatsSnapshot:
        """Current counters. ``active`` comes straight from the task set."""
        return self._stats.snapshot(active=len(self._tasks))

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
                "shutting down: waiting up to %.0fs for %d connection(s)",
                grace,
                len(active),
            )
            _, pending = await asyncio.wait(active, timeout=grace)
            if pending:
                logger.warning(
                    "grace period over: cancelling %d connection(s)", len(pending)
                )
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
        # asyncio runs this callback as its own task, one per accepted client.
        client = _format_addr(writer.get_extra_info("peername"))
        if self._closing or len(self._tasks) >= self._max_connections:
            reason = "shutting down" if self._closing else "connection limit reached"
            self._stats.record_rejected()
            logger.warning("rejecting %s: %s", client, reason)
            await close_writers(writer)  # fail fast: the client sees an immediate EOF
            return

        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        conn = ConnectionStats(client=client)
        logger.info("accepted client=%s active=%d", client, len(self._tasks))
        try:
            await handle_client(
                reader,
                writer,
                self._pool,
                self._connect_timeout,
                self._idle_timeout,
                conn,
            )
        except Exception:  # a bug while serving one client must not affect others
            logger.exception("unexpected error while serving %s", client)
        finally:
            # Runs on success, failure and cancellation. There is no await in
            # here, so the count, the totals and the log line stay consistent.
            conn.finish()
            self._tasks.discard(task)
            self._stats.record(conn)
            _log_closed(conn, active=len(self._tasks))

    def _require_server(self) -> asyncio.Server:
        if self._server is None:
            raise RuntimeError("proxy not started")
        return self._server


async def report_periodically(proxy: Proxy, interval: float) -> None:
    """Log a statistics summary every ``interval`` seconds until cancelled."""
    while True:
        await asyncio.sleep(interval)
        logger.info("statistics: %s", proxy.stats().format())


async def serve(
    proxy: Proxy,
    shutdown_grace: float = DEFAULT_SHUTDOWN_GRACE,
    stats_interval: float | None = None,
    health_interval: float | None = None,
    health_timeout: float = DEFAULT_CONNECT_TIMEOUT,
) -> None:
    """Run the proxy until SIGINT or SIGTERM, then shut it down gracefully (Unix)."""
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    signals = (signal.SIGINT, signal.SIGTERM)
    for sig in signals:
        # Turns the OS signal into an ordinary callback on the event loop.
        loop.add_signal_handler(sig, stop.set)
    background: list[asyncio.Task[None]] = []
    started = False
    try:
        await proxy.start()
        started = True
        if stats_interval is not None:
            background.append(
                asyncio.create_task(report_periodically(proxy, stats_interval))
            )
        if health_interval is not None:
            background.append(
                asyncio.create_task(
                    run_health_checks(proxy.pool, health_interval, health_timeout)
                )
            )
        await stop.wait()
        logger.info("stop signal received")
    finally:
        for sig in signals:
            loop.remove_signal_handler(sig)
        for task in background:
            task.cancel()
        await asyncio.gather(*background, return_exceptions=True)
        await proxy.shutdown(shutdown_grace)
        if started:  # not after a failed start: there is nothing to report
            logger.info("final statistics: %s", proxy.stats().format())