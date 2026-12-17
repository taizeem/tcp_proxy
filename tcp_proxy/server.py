"""TCP listener: creates the listening socket and accepts client connections."""

from __future__ import annotations

import logging
import socket
import time
from collections.abc import Callable
from types import TracebackType
from typing import Self

logger = logging.getLogger(__name__)

Address = tuple[str, int]
ClientHandler = Callable[[socket.socket, Address], None]

# Pause after a failed accept() so a persistent error (e.g. out of file
# descriptors) doesn't turn the loop into a 100% CPU spin.
ACCEPT_ERROR_DELAY = 0.1


class Listener:
    """A listening TCP socket bound to (host, port)."""

    def __init__(self, host: str, port: int, backlog: int = 128) -> None:
        self._host = host
        self._port = port
        self._backlog = backlog
        self._sock: socket.socket | None = None
        self._closed = False

    def start(self) -> None:
        """Create the socket, bind it, and start listening."""
        if self._sock is not None:
            raise RuntimeError("listener already started")

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((self._host, self._port))
            sock.listen(self._backlog)
        except OSError:
            sock.close()  # don't leak the file descriptor if setup fails
            raise

        self._sock = sock
        logger.info("listening on %s:%d", *self.address)

    @property
    def address(self) -> Address:
        """The actual bound address (useful when port 0 was requested)."""
        host, port = self._require_sock().getsockname()
        return host, port

    @property
    def closed(self) -> bool:
        return self._closed

    def accept(self) -> tuple[socket.socket, Address]:
        """Block until a client connects; return (client_socket, client_address)."""
        client_sock, addr = self._require_sock().accept()
        return client_sock, (addr[0], addr[1])

    def close(self) -> None:
        """Close the listening socket. Safe to call more than once."""
        self._closed = True
        if self._sock is not None:
            self._sock.close()
            logger.info("listener closed")

    def _require_sock(self) -> socket.socket:
        if self._sock is None:
            raise RuntimeError("listener not started")
        return self._sock

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


def close_client(client_sock: socket.socket, client_addr: Address) -> None:
    """Placeholder handler: log the client and hang up."""
    logger.info("closing connection from %s:%d", *client_addr)
    client_sock.close()


def serve_forever(listener: Listener, handle_client: ClientHandler = close_client) -> None:
    """Accept clients in a loop and pass each one to ``handle_client``."""
    try:
        while not listener.closed:
            try:
                client_sock, client_addr = listener.accept()
            except OSError as exc:
                if listener.closed:
                    break
                logger.warning("accept() failed: %s", exc)
                time.sleep(ACCEPT_ERROR_DELAY)
                continue

            logger.info("accepted connection from %s:%d", *client_addr)
            try:
                handle_client(client_sock, client_addr)
            except Exception:
                logger.exception("handler failed for %s:%d", *client_addr)
                client_sock.close()
    except KeyboardInterrupt:
        logger.info("interrupted, shutting down")
    finally:
        listener.close()