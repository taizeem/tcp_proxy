import time

import pytest

from tcp_proxy.stats import ConnectionStats, Outcome, ProxyStats, format_bytes


def finished(outcome: Outcome, to_backend: int = 0, to_client: int = 0) -> ConnectionStats:
    conn = ConnectionStats(
        client="127.0.0.1:1", outcome=outcome, to_backend=to_backend, to_client=to_client
    )
    conn.finish()
    return conn


def test_a_new_record_defaults_to_error() -> None:
    assert ConnectionStats(client="127.0.0.1:1").outcome is Outcome.ERROR


def test_finish_freezes_the_duration() -> None:
    conn = ConnectionStats(client="127.0.0.1:1", started=time.monotonic() - 5)
    assert conn.duration is None
    conn.finish()
    first = conn.duration
    assert first is not None and first >= 5
    conn.finish()
    assert conn.duration == first


def test_snapshot_totals_and_failure_counts() -> None:
    stats = ProxyStats()
    stats.record(finished(Outcome.COMPLETED, 10, 20))
    stats.record(finished(Outcome.COMPLETED, 1, 2))
    stats.record(finished(Outcome.IDLE_TIMEOUT, 5, 0))
    stats.record(finished(Outcome.BACKEND_FAILED))
    stats.record(finished(Outcome.RESET, 3, 3))
    stats.record(finished(Outcome.CANCELLED))
    stats.record_rejected()

    snap = stats.snapshot(active=2)

    assert snap.active == 2
    assert snap.rejected == 1
    assert snap.finished == 6
    assert snap.failed == 2  # backend_failed + reset; timeouts and cancels are not failures
    assert snap.count(Outcome.COMPLETED) == 2
    assert snap.count(Outcome.ERROR) == 0
    assert (snap.bytes_to_backend, snap.bytes_to_client) == (19, 25)
    assert snap.uptime >= 0


def test_snapshot_is_a_copy() -> None:
    stats = ProxyStats()
    snap = stats.snapshot(active=0)
    stats.record(finished(Outcome.COMPLETED))
    assert snap.finished == 0
    assert stats.snapshot(active=0).finished == 1


def test_format_contains_the_key_numbers() -> None:
    stats = ProxyStats()
    stats.record(finished(Outcome.COMPLETED, 2048, 0))
    stats.record_rejected()
    text = stats.snapshot(active=3).format()
    for expected in ("active=3", "finished=1", "failed=0", "rejected=1", "to_backend=2.0 KiB"):
        assert expected in text


@pytest.mark.parametrize(
    ("count", "expected"),
    [
        (0, "0 B"),
        (1023, "1023 B"),
        (1024, "1.0 KiB"),
        (1536, "1.5 KiB"),
        (1024**2, "1.0 MiB"),
        (1024**3, "1.0 GiB"),
        (1024**4, "1.0 TiB"),
    ],
)
def test_format_bytes(count: int, expected: str) -> None:
    assert format_bytes(count) == expected