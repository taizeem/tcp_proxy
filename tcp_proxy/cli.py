"""Command-line entry point: wires the parsed configuration to the proxy."""

from __future__ import annotations

import asyncio
import logging
import resource
from collections.abc import Sequence

from tcp_proxy.async_proxy import Proxy, serve
from tcp_proxy.config import Config, parse_args
from tcp_proxy.logging_config import configure_logging

logger = logging.getLogger(__name__)  # "tcp_proxy.cli": inside our configured logger tree

# Descriptors needed beyond the two per connection: the listening socket,
# the event loop's internals, stdio, and a safety margin.
FD_OVERHEAD = 20

EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_INTERRUPTED = 130  # 128 + SIGINT (2): the shell convention for "killed by Ctrl+C"

def fd_limit_problem(max_connections: int) -> str | None:
    """Return a warning if the descriptor limit is too low for ``max_connections``."""
    soft_limit, _hard_limit = resource.getrlimit(resource.RLIMIT_NOFILE)
    needed = 2 * max_connections + FD_OVERHEAD  # client socket + backend socket each
    if soft_limit == resource.RLIM_INFINITY or needed <= soft_limit:
        return None
    return (
        f"--max-connections {max_connections} can need about {needed} file "
        f"descriptors but the limit is {soft_limit} (see `ulimit -n`); under "
        f"load, accept() would fail with 'Too many open files'"
    )


def build_proxy(config: Config) -> Proxy:
    return Proxy(
        config.listen_host,
        config.listen_port,
        config.backend_host,
        config.backend_port,
        connect_timeout=config.connect_timeout,
        idle_timeout=config.idle_timeout,
        max_connections=config.max_connections,
        extra_backends=config.extra_backends,
        backend_cooldown=config.backend_cooldown,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Run the proxy until SIGINT/SIGTERM. Returns the process exit status."""
    config = parse_args(argv)  # exits with status 2 on bad usage
    configure_logging(config.log_level)

    problem = fd_limit_problem(config.max_connections)
    if problem is not None:
        logger.warning(problem)

    proxy = build_proxy(config)
    try:
                asyncio.run(
            serve(
                proxy,
                config.shutdown_grace,
                config.stats_interval,
                config.health_interval,
                config.connect_timeout,
            )
        )
    except OSError as exc:  # port in use, permission denied, bad listen address...
        logger.error(
            "cannot start proxy on %s:%d: %s", config.listen_host, config.listen_port, exc
        )
        return EXIT_FAILURE
    except KeyboardInterrupt:
        # serve() handles the first Ctrl+C itself and shuts down gracefully. A
        # second one, during the grace period, means "stop waiting": asyncio.run
        # cancels the remaining connections, closing their sockets, and we exit.
        logger.warning("interrupted again during shutdown: exiting")
        return EXIT_INTERRUPTED
    return EXIT_OK