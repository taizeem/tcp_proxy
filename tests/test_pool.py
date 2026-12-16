import pytest

from tcp_proxy.pool import Backend, BackendPool

ADDRESSES = [("a", 1), ("b", 2), ("c", 3)]
COOLDOWN = 10


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def pool(clock: FakeClock) -> BackendPool:
    return BackendPool(ADDRESSES, cooldown=COOLDOWN, clock=clock)


def first_choices(pool: BackendPool, count: int) -> list[str]:
    return [pool.candidates()[0].host for _ in range(count)]


def hosts(backends: list[Backend]) -> list[str]:
    return [b.host for b in backends]


def test_rotates_through_the_backends(pool: BackendPool) -> None:
    assert first_choices(pool, 6) == list("abcabc")


def test_every_backend_is_listed_as_a_fallback(pool: BackendPool) -> None:
    assert sorted(hosts(pool.candidates())) == ["a", "b", "c"]


def test_failed_backend_is_skipped(pool: BackendPool) -> None:
    bad = pool.backends[1]
    pool.report_failure(bad)
    assert not bad.healthy
    for _ in range(4):
        assert "b" not in hosts(pool.candidates())


def test_load_stays_even_when_one_backend_is_down(pool: BackendPool) -> None:
    pool.report_failure(pool.backends[1])
    picks = first_choices(pool, 6)
    assert picks.count("a") == 3 and picks.count("c") == 3  # no double load on a neighbour


def test_backend_gets_a_trial_once_the_cooldown_is_over(
    pool: BackendPool, clock: FakeClock
) -> None:
    bad = pool.backends[1]
    pool.report_failure(bad)
    clock.now += COOLDOWN - 0.1
    assert bad not in pool.candidates()
    clock.now += 0.1
    assert bad in pool.candidates()
    assert not bad.healthy  # still unproven until a connection succeeds


def test_failed_trial_restarts_the_cooldown(pool: BackendPool, clock: FakeClock) -> None:
    bad = pool.backends[1]
    pool.report_failure(bad)
    clock.now += COOLDOWN
    pool.report_failure(bad)  # the trial connection failed too
    clock.now += COOLDOWN / 2
    assert bad not in pool.candidates()


def test_success_restores_a_backend(pool: BackendPool) -> None:
    bad = pool.backends[1]
    pool.report_failure(bad)
    pool.report_success(bad)
    assert bad.healthy
    assert bad in pool.candidates()


def test_when_everything_is_down_every_backend_is_tried(pool: BackendPool) -> None:
    for backend in pool.backends:
        pool.report_failure(backend)
    assert sorted(hosts(pool.candidates())) == ["a", "b", "c"]  # panic mode


def test_at_least_one_backend_is_required() -> None:
    with pytest.raises(ValueError):
        BackendPool([])


def test_backend_text_form() -> None:
    assert str(Backend("example.com", 80)) == "example.com:80"
    assert str(Backend("::1", 9000)) == "[::1]:9000"