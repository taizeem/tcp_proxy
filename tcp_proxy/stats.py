"""Traffic statistics: per-connection records and proxy-wide counters."""

from __future__ import annotations

import enum
import time
from collections import Counter
from dataclasses import dataclass, field


class Outcome(enum.Enum):
    """Why a connection ended."""

    COMPLETED = "completed"  # both directions reached EOF cleanly
    IDLE_TIMEOUT = "idle_timeout"  # no traffic for the idle limit
    BACKEND_FAILED = "backend_failed"  # could not connect to the backend
    RESET = "reset"  # a socket error aborted the connection
    CANCELLED = "cancelled"  # cancelled during shutdown
    ERROR = "error"  # unexpected failure inside the proxy


FAILURE_OUTCOMES = frozenset({Outcome.BACKEND_FAILED, Outcome.RESET, Outcome.ERROR})


@dataclass
class ConnectionStats:
    """Everything we know about one client connection. Updated while it runs."""

    client: str  # "host:port" of the client
    backend: str | None = None  # the backend: configured target, then actual peer
    via: str | None = None  # the proxy's own address on the backend connection
    to_backend: int = 0  # bytes forwarded client -> backend
    to_client: int = 0  # bytes forwarded backend -> client
    # Pessimistic default: any code path that forgets to set an outcome
    # shows up as an error rather than being reported as a success.
    outcome: Outcome = Outcome.ERROR
    aborted: bool = False  # set when a socket error tears both sides down
    started: float = field(default_factory=time.monotonic)
    duration: float | None = None

    def finish(self) -> None:
        """Freeze the duration. Calling it again keeps the first value."""
        if self.duration is None:
            self.duration = time.monotonic() - self.started


def format_bytes(count: int) -> str:
    """Human-readable size: 0 B, 1.5 KiB, 3.2 MiB..."""
    if count < 1024:
        return f"{count} B"
    size = float(count)
    for unit in ("KiB", "MiB", "GiB"):
        size /= 1024
        if size < 1024:
            return f"{size:.1f} {unit}"
    return f"{size / 1024:.1f} TiB"


@dataclass(frozen=True)
class StatsSnapshot:
    """An immutable copy of the counters at one moment."""

    uptime: float
    active: int  # gauge: connections being served right now
    rejected: int  # clients turned away by the connection limit or shutdown
    outcomes: dict[Outcome, int]  # finished connections, by how they ended
    bytes_to_backend: int
    bytes_to_client: int

    def count(self, outcome: Outcome) -> int:
        return self.outcomes.get(outcome, 0)

    @property
    def finished(self) -> int:
        return sum(self.outcomes.values())

    @property
    def failed(self) -> int:
        return sum(self.count(outcome) for outcome in FAILURE_OUTCOMES)

    def format(self) -> str:
        return (
            f"uptime={self.uptime:.0f}s active={self.active} "
            f"finished={self.finished} failed={self.failed} "
            f"idle_timeouts={self.count(Outcome.IDLE_TIMEOUT)} "
            f"rejected={self.rejected} "
            f"to_backend={format_bytes(self.bytes_to_backend)} "
            f"to_client={format_bytes(self.bytes_to_client)}"
        )


class ProxyStats:
    """Proxy-wide counters.

    Everything runs on one event-loop thread and no update contains an
    ``await``, so plain integers are safe without locks.
    """

    def __init__(self) -> None:
        self._started = time.monotonic()
        self._outcomes: Counter[Outcome] = Counter()
        self._rejected = 0
        self._bytes_to_backend = 0
        self._bytes_to_client = 0

    def record(self, conn: ConnectionStats) -> None:
        """Add a finished connection to the totals."""
        self._outcomes[conn.outcome] += 1
        self._bytes_to_backend += conn.to_backend
        self._bytes_to_client += conn.to_client

    def record_rejected(self) -> None:
        self._rejected += 1

    def snapshot(self, active: int) -> StatsSnapshot:
        """Copy the counters. ``active`` comes from the caller's own bookkeeping."""
        return StatsSnapshot(
            uptime=time.monotonic() - self._started,
            active=active,
            rejected=self._rejected,
            outcomes=dict(self._outcomes),
            bytes_to_backend=self._bytes_to_backend,
            bytes_to_client=self._bytes_to_client,
        )