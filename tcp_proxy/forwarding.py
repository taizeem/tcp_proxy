"""Bidirectional byte forwarding between two connected sockets."""

from __future__ import annotations

import logging
import socket
import threading
from dataclasses import dataclass

logger = logging.getLogger(__name__)

# Upper bound for one recv(). Larger chunks mean fewer system calls; smaller
# ones use less memory per connection. 64 KiB is a common middle ground.
CHUNK_SIZE = 64 * 1024


@dataclass
class RelayResult:
    """Bytes copied in each direction."""

    a_to_b: int = 0
    b_to_a: int = 0


def _shutdown(sock: socket.socket, how: int) -> None:
    try:
        sock.shutdown(how)
    except OSError:
        pass  # already disconnected, so there is nothing left to shut down


def pump(src: socket.socket, dst: socket.socket, label: str = "") -> int:
    """Copy bytes from ``src`` to ``dst`` until EOF or error.

    On EOF the end of the stream is passed on to ``dst`` (half-close), leaving
    the opposite direction free to continue. On error both sockets are shut
    down in both directions, which also wakes the thread pumping the other way.
    Returns the number of bytes forwarded.
    """
    total = 0
    try:
        while True:
            chunk = src.recv(CHUNK_SIZE)
            if not chunk:  # b"" means the peer sent FIN: no more data will come
                logger.debug("%s: EOF after %d bytes", label, total)
                _shutdown(dst, socket.SHUT_WR)
                break
            dst.sendall(chunk)  # may block: that is the backpressure
            total += len(chunk)
    except OSError as exc:
        logger.debug("%s: aborted after %d bytes: %s", label, total, exc)
        _shutdown(src, socket.SHUT_RDWR)
        _shutdown(dst, socket.SHUT_RDWR)
    return total


def relay(a: socket.socket, b: socket.socket) -> RelayResult:
    """Forward bytes in both directions until both directions are finished.

    Blocks until done. Does not close the sockets: the caller owns them.
    """
    result = RelayResult()

    def reverse() -> None:
        result.b_to_a = pump(b, a, "b->a")

    thread = threading.Thread(target=reverse, name="relay-b-to-a", daemon=True)
    thread.start()
    result.a_to_b = pump(a, b, "a->b")  # this direction runs in the calling thread
    thread.join()
    return result