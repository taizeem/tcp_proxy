"""Command-line configuration: option definitions, validation, and the Config type."""

from __future__ import annotations

import argparse
import math
from collections.abc import Sequence
from dataclasses import dataclass

from tcp_proxy.async_proxy import (
    DEFAULT_IDLE_TIMEOUT,
    DEFAULT_MAX_CONNECTIONS,
    DEFAULT_SHUTDOWN_GRACE,
)
from tcp_proxy.backend import DEFAULT_CONNECT_TIMEOUT
from tcp_proxy.pool import DEFAULT_BACKEND_COOLDOWN

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
DEFAULT_LISTEN_HOST = "127.0.0.1"  # local only; exposing the proxy is an explicit choice
DEFAULT_LISTEN_PORT = 8080


@dataclass(frozen=True)
class Config:
    """Validated settings for one run of the proxy."""

    listen_host: str
    listen_port: int
    backend_host: str
    backend_port: int
    connect_timeout: float
    idle_timeout: float | None  # None means "never time out idle connections"
    max_connections: int
    shutdown_grace: float
    stats_interval: float | None  # None means "no periodic statistics"
    log_level: str
    extra_backends: tuple[tuple[str, int], ...] = ()
    backend_cooldown: float = DEFAULT_BACKEND_COOLDOWN
    health_interval: float | None = None  # None means "no active health checks"


# --- validators: each turns a raw string into a typed value or a clear error --------


def _hostname(value: str) -> str:
    host = value.strip()
    if not host:
        raise argparse.ArgumentTypeError("host must not be empty")
    return host


def _port(value: str, minimum: int) -> int:
    try:
        port = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid port {value!r}: not an integer") from None
    if not minimum <= port <= 65535:
        raise argparse.ArgumentTypeError(
            f"port must be between {minimum} and 65535, got {port}"
        )
    return port


def listen_port(value: str) -> int:
    return _port(value, 0)  # 0 asks the OS for any free port


def backend_port(value: str) -> int:
    return _port(value, 1)  # connecting to port 0 is never meaningful

def backend_address(value: str) -> tuple[str, int]:
    """Parse HOST:PORT. IPv6 literals need brackets: [::1]:9000."""
    host, separator, port_text = value.rpartition(":")
    if not separator or not host:
        raise argparse.ArgumentTypeError(f"expected HOST:PORT, got {value!r}")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    elif ":" in host:
        raise argparse.ArgumentTypeError(
            f"write IPv6 addresses in brackets, e.g. [::1]:9000 (got {value!r})"
        )
    return _hostname(host), backend_port(port_text)


def _finite_number(value: str) -> float:
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid number: {value!r}") from None
    if not math.isfinite(number):  # rejects nan and inf
        raise argparse.ArgumentTypeError(f"number must be finite, got {value!r}")
    return number


def positive_seconds(value: str) -> float:
    number = _finite_number(value)
    if number <= 0:
        raise argparse.ArgumentTypeError(f"must be greater than 0, got {value}")
    return number


def non_negative_seconds(value: str) -> float:
    number = _finite_number(value)
    if number < 0:
        raise argparse.ArgumentTypeError(f"must not be negative, got {value}")
    return number


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid integer: {value!r}") from None
    if number < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {number}")
    return number


# --- parser ----------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tcp_proxy",
        description="A TCP reverse proxy: forwards each client connection to a backend.",
        allow_abbrev=False,  # --back must not silently mean --backend
    )

    listening = parser.add_argument_group("listening side")
    listening.add_argument(
        "--listen",
        dest="listen_host",
        type=_hostname,
        default=DEFAULT_LISTEN_HOST,
        metavar="ADDRESS",
        help="address to listen on; use 0.0.0.0 for all interfaces (default: %(default)s)",
    )
    listening.add_argument(
        "--port",
        dest="listen_port",
        type=listen_port,
        default=DEFAULT_LISTEN_PORT,
        metavar="PORT",
        help="port to listen on; 0 picks a free port (default: %(default)s)",
    )

    backend = parser.add_argument_group("backend")
    backend.add_argument(
        "--backend",
        dest="backend_host",
        type=_hostname,
        required=True,
        metavar="HOST",
        help="backend address or hostname",
    )
    backend.add_argument(
        "--backend-port",
        dest="backend_port",
        type=backend_port,
        required=True,
        metavar="PORT",
        help="backend port",
    )

    backend.add_argument(
        "--extra-backend",
        dest="extra_backends",
        type=backend_address,
        action="append",
        default=[],
        metavar="HOST:PORT",
        help="additional backend; repeat for more. Clients are spread "
        "round-robin across all backends",
    )
    backend.add_argument(
        "--backend-cooldown",
        type=positive_seconds,
        default=DEFAULT_BACKEND_COOLDOWN,
        metavar="SECONDS",
        help="how long a failed backend is skipped before it is tried again "
        "(default: %(default)s)",
    )

    backend.add_argument(
        "--health-interval",
        type=non_negative_seconds,
        default=0.0,
        metavar="SECONDS",
        help="probe every backend with a TCP connect this often; 0 disables "
        "(default: %(default)s)",
    )
    limits = parser.add_argument_group("timeouts and limits")
    limits.add_argument(
        "--connect-timeout",
        type=positive_seconds,
        default=DEFAULT_CONNECT_TIMEOUT,
        metavar="SECONDS",
        help="max time to resolve and connect to the backend (default: %(default)s)",
    )
    limits.add_argument(
        "--idle-timeout",
        type=non_negative_seconds,
        default=DEFAULT_IDLE_TIMEOUT,
        metavar="SECONDS",
        help="close a connection after this long without traffic in either "
        "direction; 0 disables (default: %(default)s)",
    )
    limits.add_argument(
        "--max-connections",
        type=positive_int,
        default=DEFAULT_MAX_CONNECTIONS,
        metavar="N",
        help="max simultaneous client connections; extra clients are closed "
        "immediately (default: %(default)s)",
    )
    limits.add_argument(
        "--shutdown-grace",
        type=non_negative_seconds,
        default=DEFAULT_SHUTDOWN_GRACE,
        metavar="SECONDS",
        help="on SIGINT/SIGTERM, how long active connections may finish "
        "before being cancelled (default: %(default)s)",
    )
    limits.add_argument(
        "--stats-interval",
        type=non_negative_seconds,
        default=0.0,
        metavar="SECONDS",
        help="log a statistics summary every N seconds; 0 disables (default: %(default)s)",
    )

    parser.add_argument(
        "--log-level",
        type=str.upper,  # lets users type "debug" or "DEBUG"
        choices=LOG_LEVELS,
        default="INFO",
        metavar="LEVEL",
        help="one of: %(choices)s (default: %(default)s)",
    )
    return parser


def parse_args(argv: Sequence[str] | None = None) -> Config:
    """Parse ``argv`` (default: ``sys.argv[1:]``). Exits with status 2 on bad usage."""
    ns = build_parser().parse_args(argv)
    return Config(
        listen_host=ns.listen_host,
        listen_port=ns.listen_port,
        backend_host=ns.backend_host,
        backend_port=ns.backend_port,
        connect_timeout=ns.connect_timeout,
        idle_timeout=None if ns.idle_timeout == 0 else ns.idle_timeout,
        max_connections=ns.max_connections,
        shutdown_grace=ns.shutdown_grace,
        stats_interval=None if ns.stats_interval == 0 else ns.stats_interval,
        log_level=ns.log_level,
        extra_backends=tuple(ns.extra_backends),
        backend_cooldown=ns.backend_cooldown,
        health_interval=None if ns.health_interval == 0 else ns.health_interval,
    )