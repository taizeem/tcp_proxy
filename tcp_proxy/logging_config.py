"""Logging setup for the proxy."""

from __future__ import annotations

import logging

PACKAGE_LOGGER = "tcp_proxy"
LOG_FORMAT = "%(asctime)s %(levelname)-7s %(name)s: %(message)s"


def configure_logging(level: str = "INFO") -> None:
    """Send the proxy's log records to stderr at the given level (e.g. "debug")."""
    numeric = logging.getLevelNamesMapping().get(level.upper())
    if numeric is None:
        raise ValueError(f"unknown log level: {level!r}")

    logger = logging.getLogger(PACKAGE_LOGGER)
    logger.setLevel(numeric)
    logger.propagate = False  # we own the output; don't duplicate it via the root logger
    if not logger.handlers:  # calling this twice must not print every line twice
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(LOG_FORMAT))
        logger.addHandler(handler)