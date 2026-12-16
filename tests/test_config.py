import pytest

from tcp_proxy.async_proxy import (
    DEFAULT_IDLE_TIMEOUT,
    DEFAULT_MAX_CONNECTIONS,
    DEFAULT_SHUTDOWN_GRACE,
)
from tcp_proxy.backend import DEFAULT_CONNECT_TIMEOUT
from tcp_proxy.config import Config, parse_args

REQUIRED = ["--backend", "127.0.0.1", "--backend-port", "9000"]


def parse(*extra: str) -> Config:
    return parse_args([*REQUIRED, *extra])


def assert_usage_error(argv: list[str], capsys: pytest.CaptureFixture[str]) -> str:
    with pytest.raises(SystemExit) as info:
        parse_args(argv)
    assert info.value.code == 2  # the conventional "usage error" status
    return capsys.readouterr().err


def test_defaults() -> None:
    config = parse()
    assert config == Config(
        listen_host="127.0.0.1",
        listen_port=8080,
        backend_host="127.0.0.1",
        backend_port=9000,
        connect_timeout=DEFAULT_CONNECT_TIMEOUT,
        idle_timeout=DEFAULT_IDLE_TIMEOUT,
        max_connections=DEFAULT_MAX_CONNECTIONS,
        shutdown_grace=DEFAULT_SHUTDOWN_GRACE,
        log_level="INFO",
        stats_interval=None,
    )


def test_the_example_command_from_the_spec() -> None:
    config = parse_args(
        ["--listen", "127.0.0.1", "--port", "8080", "--backend", "127.0.0.1", "--backend-port", "9000"]
    )
    assert (config.listen_host, config.listen_port) == ("127.0.0.1", 8080)
    assert (config.backend_host, config.backend_port) == ("127.0.0.1", 9000)


def test_every_option_can_be_set() -> None:
    config = parse_args(
        [
            "--listen", "0.0.0.0",
            "--port", "0",
            "--backend", "backend.internal",
            "--backend-port", "443",
            "--connect-timeout", "2.5",
            "--idle-timeout", "60",
            "--max-connections", "10",
            "--shutdown-grace", "3",
             "--stats-interval", "30",
            "--log-level", "debug",
        ]
    )
    assert config == Config(
        listen_host="0.0.0.0",
        listen_port=0,
        backend_host="backend.internal",
        backend_port=443,
        connect_timeout=2.5,
        idle_timeout=60.0,
        max_connections=10,
        shutdown_grace=3.0,
        stats_interval=30.0,
        log_level="DEBUG",  # normalised to upper case
    )


def test_idle_timeout_zero_disables_it() -> None:
    assert parse("--idle-timeout", "0").idle_timeout is None

def test_stats_interval_zero_disables_reporting() -> None:
    assert parse("--stats-interval", "0").stats_interval is None


@pytest.mark.parametrize("missing", ["--backend", "--backend-port"])
def test_backend_is_required(missing: str, capsys: pytest.CaptureFixture[str]) -> None:
    argv = list(REQUIRED)
    index = argv.index(missing)
    del argv[index : index + 2]
    assert missing in assert_usage_error(argv, capsys)


@pytest.mark.parametrize("value", ["abc", "-1", "65536", "1.5", ""])
def test_invalid_listen_ports_are_rejected(
    value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    err = assert_usage_error([*REQUIRED, "--port", value], capsys)
    assert "--port" in err


@pytest.mark.parametrize("value", ["0", "65536", "abc"])
def test_invalid_backend_ports_are_rejected(
    value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    err = assert_usage_error(["--backend", "h", "--backend-port", value], capsys)
    assert "--backend-port" in err


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", "soon"])
def test_invalid_connect_timeouts_are_rejected(
    value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert_usage_error([*REQUIRED, "--connect-timeout", value], capsys)


@pytest.mark.parametrize("option", ["--idle-timeout", "--shutdown-grace"])
@pytest.mark.parametrize("value", ["-1", "nan", "inf"])
def test_invalid_non_negative_timeouts_are_rejected(
    option: str, value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert_usage_error([*REQUIRED, option, value], capsys)


@pytest.mark.parametrize("value", ["0", "-5", "1.5", "many"])
def test_invalid_connection_limits_are_rejected(
    value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert_usage_error([*REQUIRED, "--max-connections", value], capsys)


def test_unknown_log_level_is_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    err = assert_usage_error([*REQUIRED, "--log-level", "loud"], capsys)
    assert "DEBUG" in err  # the message lists the valid choices


def test_empty_host_is_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    assert_usage_error(["--backend", "  ", "--backend-port", "9000"], capsys)


def test_option_abbreviations_are_not_accepted(capsys: pytest.CaptureFixture[str]) -> None:
    assert_usage_error(["--backen", "127.0.0.1", "--backend-port", "9000"], capsys)


def test_help_exits_successfully(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as info:
        parse_args(["--help"])
    assert info.value.code == 0
    assert "--backend-port" in capsys.readouterr().out

def test_extra_backends_default_to_none() -> None:
    assert parse().extra_backends == ()


def test_extra_backends_can_be_repeated() -> None:
    config = parse("--extra-backend", "10.0.0.2:9000", "--extra-backend", "[::1]:9001")
    assert config.extra_backends == (("10.0.0.2", 9000), ("::1", 9001))


@pytest.mark.parametrize(
    "value", ["nohost", "host:", ":80", "host:0", "host:99999", "a:b:80", "[]:80"]
)
def test_invalid_extra_backends_are_rejected(
    value: str, capsys: pytest.CaptureFixture[str]
) -> None:
    err = assert_usage_error([*REQUIRED, "--extra-backend", value], capsys)
    assert "--extra-backend" in err


def test_backend_cooldown_is_validated(capsys: pytest.CaptureFixture[str]) -> None:
    assert parse("--backend-cooldown", "3").backend_cooldown == 3.0
    assert_usage_error([*REQUIRED, "--backend-cooldown", "0"], capsys)

def test_health_interval_option(capsys: pytest.CaptureFixture[str]) -> None:
    assert parse().health_interval is None
    assert parse("--health-interval", "0").health_interval is None
    assert parse("--health-interval", "5").health_interval == 5.0
    assert_usage_error([*REQUIRED, "--health-interval", "-1"], capsys)