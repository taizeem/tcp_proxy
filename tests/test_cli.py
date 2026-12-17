
import asyncio
import logging
import queue
import re
import resource
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from tcp_proxy.cli import FD_OVERHEAD, fd_limit_problem, main
from tcp_proxy.logging_config import PACKAGE_LOGGER
from tcp_proxy.server import Listener
from tests.conftest import EchoServer

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def restore_logger() -> Iterator[None]:
    """main() configures logging globally; undo that after each test."""
    logger = logging.getLogger(PACKAGE_LOGGER)
    handlers, level, propagate = logger.handlers[:], logger.level, logger.propagate
    yield
    logger.handlers[:] = handlers
    logger.setLevel(level)
    logger.propagate = propagate


# --- fd limit check ------------------------------------------------------------


def test_no_warning_when_the_limit_is_high_enough(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(resource, "getrlimit", lambda _which: (1024, 4096))
    assert fd_limit_problem(100) is None


def test_warning_when_the_limit_is_too_low(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(resource, "getrlimit", lambda _which: (256, 4096))
    message = fd_limit_problem(200)
    assert message is not None
    assert str(2 * 200 + FD_OVERHEAD) in message and "256" in message


def test_boundary_is_inclusive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(resource, "getrlimit", lambda _which: (2 * 50 + FD_OVERHEAD, 4096))
    assert fd_limit_problem(50) is None
    assert fd_limit_problem(51) is not None


def test_unlimited_descriptors_never_warn(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        resource, "getrlimit", lambda _which: (resource.RLIM_INFINITY, resource.RLIM_INFINITY)
    )
    assert fd_limit_problem(10**9) is None


# --- main() ---------------------------------------------------------------------


@pytest.mark.usefixtures("restore_logger")
def test_port_already_in_use_returns_failure_status(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with Listener("127.0.0.1", 0) as occupied:
        host, port = occupied.address
        status = main(
            ["--listen", host, "--port", str(port), "--backend", "127.0.0.1", "--backend-port", "9"]
        )
    assert status == 1
    assert "cannot start proxy" in capsys.readouterr().err


def test_bad_usage_exits_with_status_2(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as info:
        main(["--port", "70000"])
    assert info.value.code == 2


# --- the real thing: a separate process started with `python -m tcp_proxy` --------


def start_proxy_process(*args: str) -> tuple[subprocess.Popen[str], "queue.Queue[str]"]:
    proc = subprocess.Popen(
        [sys.executable, "-m", "tcp_proxy", *args],
        cwd=ROOT,
        stderr=subprocess.PIPE,
        text=True,
    )
    lines: queue.Queue[str] = queue.Queue()

    def collect() -> None:
        assert proc.stderr is not None
        for line in proc.stderr:
            lines.put(line)
        lines.put("")  # an empty string marks end-of-output (process exited)

    threading.Thread(target=collect, daemon=True).start()
    return proc, lines


def wait_for_line(lines: "queue.Queue[str]", pattern: str, timeout: float = 10) -> "re.Match[str]":
    deadline = time.monotonic() + timeout
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            line = lines.get(timeout=remaining)
        except queue.Empty:
            break
        if not line:
            raise AssertionError(f"process exited before logging {pattern!r}")
        if match := re.search(pattern, line):
            return match
    raise AssertionError(f"timed out waiting for {pattern!r}")


def recv_exact(sock: socket.socket, n: int) -> bytes:
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        assert chunk, "connection closed early"
        data += chunk
    return data


def test_runs_as_a_module_and_stops_cleanly_on_sigterm(echo_server: EchoServer) -> None:
    backend_host, backend_port = echo_server.address
    proc, lines = start_proxy_process(
        "--port", "0",  # let the OS pick; we read the real port from the log
        "--backend", backend_host,
        "--backend-port", str(backend_port),
        "--shutdown-grace", "2",
    )
    try:
        match = wait_for_line(lines, r"listening on (\S+):(\d+)")
        address = (match[1], int(match[2]))

        with socket.create_connection(address, timeout=5) as client:
            client.settimeout(5)
            client.sendall(b"hello")
            assert recv_exact(client, 5) == b"hello"  # client -> proxy -> echo -> client

            proc.send_signal(signal.SIGTERM)  # what `docker stop` / systemd send
            # The open connection is given the grace period; ending it lets
            # shutdown complete well before the 2 seconds are up.
        assert proc.wait(timeout=10) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()

@pytest.mark.usefixtures("restore_logger")
def test_second_interrupt_forces_exit_with_status_130(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def interrupted(coro: Any) -> None:
        coro.close()  # never awaited: avoids a "coroutine was never awaited" warning
        raise KeyboardInterrupt

    monkeypatch.setattr(asyncio, "run", interrupted)
    assert main(["--backend", "127.0.0.1", "--backend-port", "9"]) == 130