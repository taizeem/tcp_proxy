"""Backend pool: decides which backend the next client is sent to."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

logger = logging.getLogger(__name__)

DEFAULT_BACKEND_COOLDOWN = 10.0


@dataclass(eq=False)  # compared by identity: listing an address twice gives two entries
class Backend:
    """One upstream server and what we currently believe about its health."""

    host: str
    port: int
    healthy: bool = True
    retry_at: float = 0.0  # while unhealthy: the time a trial connection is allowed again

    def __str__(self) -> str:
        host = f"[{self.host}]" if ":" in self.host else self.host  # IPv6 literal
        return f"{host}:{self.port}"


class BackendPool:
    """A set of backends with round-robin selection and failure tracking."""

    def __init__(
        self,
        addresses: Sequence[tuple[str, int]],
        *,
        cooldown: float = DEFAULT_BACKEND_COOLDOWN,
        clock: Callable[[], float] = time.monotonic,  # injectable so tests control time
    ) -> None:
        if not addresses:
            raise ValueError("at least one backend is required")
        self._backends = tuple(Backend(host, port) for host, port in addresses)
        self._cooldown = cooldown
        self._clock = clock
        self._cursor = 0  # counts selections; picks the rotation's starting point

    @property
    def backends(self) -> tuple[Backend, ...]:
        return self._backends

    def candidates(self) -> list[Backend]:
        """Backends to try for one new client, best first.

        Usable backends (healthy, or unhealthy with the cooldown over) are
        rotated so each call starts with a different one; the rest of the list
        is the failover order. If nothing is usable, every backend is returned
        (panic mode): stale health data must not turn into an outage.
        """
        now = self._clock()
        usable = [b for b in self._backends if b.healthy or now >= b.retry_at]
        if not usable:
            usable = list(self._backends)
        start = self._cursor % len(usable)
        self._cursor += 1
        return usable[start:] + usable[:start]

    def report_success(self, backend: Backend) -> None:
        if not backend.healthy:
            logger.info("backend %s is healthy again", backend)
        backend.healthy = True

    def report_failure(self, backend: Backend) -> None:
        if backend.healthy:
            logger.warning(
                "backend %s marked unhealthy; skipping it for %.0fs", backend, self._cooldown
            )
        backend.healthy = False
        backend.retry_at = self._clock() + self._cooldown  # a failed trial restarts the wait