import asyncio
from collections.abc import Collection
from datetime import datetime

import pytest

from leaderboard.domain import DependencyUnavailableError, MatchRecord, RateLimitedError
from leaderboard.protected import DegradingPlayerDirectory, ProtectedHistoryReader
from leaderboard.resilience import Bulkhead, CircuitBreaker, CircuitState, RateLimiter
from tests.conftest import NOW
from tests.test_cache import ManualClock


async def fail() -> None:
    raise ConnectionError("database down")


async def succeed() -> str:
    return "ok"


def breaker(clock: ManualClock) -> CircuitBreaker:
    return CircuitBreaker(
        "postgres", (ConnectionError,), failure_threshold=3, reset_timeout=5.0, clock=clock
    )


def test_rate_limiter_allows_the_burst_then_the_rate() -> None:
    clock = ManualClock()
    limiter = RateLimiter("submit", rate=10.0, burst=2.0, clock=clock)
    limiter.check("arena")
    limiter.check("arena")

    with pytest.raises(RateLimitedError):
        limiter.check("arena")
    clock.time = 0.1  # 10 tokens per second: one more after 100 ms
    limiter.check("arena")


def test_rate_limits_are_per_key() -> None:
    limiter = RateLimiter("submit", rate=1.0, burst=1.0, clock=ManualClock())
    limiter.check("arena")

    limiter.check("racing")
    with pytest.raises(RateLimitedError):
        limiter.check("arena")


async def test_breaker_opens_after_consecutive_failures_and_refuses_at_once() -> None:
    clock = ManualClock()
    circuit = breaker(clock)
    for _ in range(3):
        with pytest.raises(ConnectionError):
            await circuit.call(fail)

    assert circuit.state is CircuitState.OPEN
    with pytest.raises(DependencyUnavailableError):
        await circuit.call(succeed)


async def test_a_success_resets_the_failure_count() -> None:
    circuit = breaker(ManualClock())
    for _ in range(2):
        with pytest.raises(ConnectionError):
            await circuit.call(fail)
    await circuit.call(succeed)
    for _ in range(2):
        with pytest.raises(ConnectionError):
            await circuit.call(fail)

    assert circuit.state is CircuitState.CLOSED


async def test_after_the_reset_timeout_one_successful_trial_closes_the_breaker() -> None:
    clock = ManualClock()
    circuit = breaker(clock)
    for _ in range(3):
        with pytest.raises(ConnectionError):
            await circuit.call(fail)

    clock.time = 5.0
    assert await circuit.call(succeed) == "ok"
    assert circuit.state is CircuitState.CLOSED


async def test_a_failed_trial_opens_the_breaker_again() -> None:
    clock = ManualClock()
    circuit = breaker(clock)
    for _ in range(3):
        with pytest.raises(ConnectionError):
            await circuit.call(fail)

    clock.time = 5.0
    with pytest.raises(ConnectionError):
        await circuit.call(fail)
    assert circuit.state is CircuitState.OPEN
    with pytest.raises(DependencyUnavailableError):
        await circuit.call(succeed)


async def test_bulkhead_refuses_calls_beyond_its_limit() -> None:
    bulkhead = Bulkhead("postgres", limit=2)
    release = asyncio.Event()

    async def hold() -> None:
        async with bulkhead.slot():
            await release.wait()

    holders = [asyncio.create_task(hold()) for _ in range(2)]
    await asyncio.sleep(0)
    with pytest.raises(DependencyUnavailableError):
        async with bulkhead.slot():
            pass
    release.set()
    await asyncio.gather(*holders)
    async with bulkhead.slot():
        pass


class BrokenDirectory:
    async def usernames(self, user_ids: Collection[int]) -> dict[int, str]:
        raise ConnectionError("database down")


async def test_ranks_are_served_without_names_while_the_database_is_down() -> None:
    directory = DegradingPlayerDirectory(
        BrokenDirectory(), breaker(ManualClock()), (ConnectionError,)
    )

    for _ in range(5):  # the breaker opens on the way; the answer stays the same
        assert await directory.usernames([1, 2]) == {}


class BrokenHistory:
    def __init__(self) -> None:
        self.calls = 0

    async def recent(
        self, game_id: str, user_id: int, since: datetime, until: datetime, limit: int
    ) -> list[MatchRecord]:
        self.calls += 1
        raise ConnectionError("database down")


async def test_history_fails_fast_once_the_breaker_is_open() -> None:
    history = BrokenHistory()
    reader = ProtectedHistoryReader(history, breaker(ManualClock()), Bulkhead("postgres", 4))
    for _ in range(3):
        with pytest.raises(ConnectionError):
            await reader.recent("arena", 1, NOW, NOW, 20)

    with pytest.raises(DependencyUnavailableError):
        await reader.recent("arena", 1, NOW, NOW, 20)
    assert history.calls == 3


async def test_a_call_that_hangs_counts_as_a_failure() -> None:
    circuit = CircuitBreaker(
        "postgres", (ConnectionError,), failure_threshold=1, reset_timeout=5.0, call_timeout=0.01
    )

    with pytest.raises(TimeoutError):
        await circuit.call(lambda: asyncio.sleep(1))
    assert circuit.state is CircuitState.OPEN
