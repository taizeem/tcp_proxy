import logging
from collections.abc import Iterator

import pytest

from tcp_proxy.logging_config import PACKAGE_LOGGER, configure_logging


@pytest.fixture
def restore_logger() -> Iterator[logging.Logger]:
    logger = logging.getLogger(PACKAGE_LOGGER)
    handlers, level, propagate = logger.handlers[:], logger.level, logger.propagate
    yield logger
    logger.handlers[:] = handlers
    logger.setLevel(level)
    logger.propagate = propagate


def test_sets_the_requested_level(restore_logger: logging.Logger) -> None:
    configure_logging("debug")
    assert restore_logger.level == logging.DEBUG


def test_is_idempotent(restore_logger: logging.Logger) -> None:
    configure_logging("INFO")
    configure_logging("WARNING")
    assert len(restore_logger.handlers) == 1
    assert restore_logger.level == logging.WARNING


def test_rejects_unknown_levels() -> None:
    with pytest.raises(ValueError):
        configure_logging("loud")