import random

import pytest

from leaderboard.clients.retry import Retrier, RetryPolicy


class TransientError(Exception):
    pass


class PermanentError(Exception):
    pass


class FlakyOperation:
    """Fails with the given errors one by one, then succeeds."""

    def __init__(self, *failures: Exception) -> None:
        self._failures = list(failures)
        self.calls = 0

    async def __call__(self) -> str:
        self.calls += 1
        if self._failures:
            raise self._failures.pop(0)
        return "ok"


class RecordingSleep:
    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)


def make_retrier(sleep: RecordingSleep, max_attempts: int = 3) -> Retrier:
    return Retrier(
        RetryPolicy(max_attempts=max_attempts, base_delay=0.1, max_delay=1.0),
        is_retryable=lambda error: isinstance(error, TransientError),
        sleep=sleep,
        rng=random.Random(42),
    )


async def test_transient_failures_are_retried_until_success() -> None:
    sleep = RecordingSleep()
    operation = FlakyOperation(TransientError(), TransientError())

    assert await make_retrier(sleep).run(operation) == "ok"
    assert operation.calls == 3
    assert len(sleep.delays) == 2


async def test_permanent_failure_is_not_retried() -> None:
    sleep = RecordingSleep()
    operation = FlakyOperation(PermanentError())

    with pytest.raises(PermanentError):
        await make_retrier(sleep).run(operation)
    assert operation.calls == 1
    assert sleep.delays == []


async def test_gives_up_after_the_last_attempt() -> None:
    sleep = RecordingSleep()
    operation = FlakyOperation(TransientError(), TransientError(), TransientError())

    with pytest.raises(TransientError):
        await make_retrier(sleep, max_attempts=3).run(operation)
    assert operation.calls == 3


def test_backoff_grows_exponentially_and_is_capped() -> None:
    policy = RetryPolicy(base_delay=0.1, max_delay=1.0)
    rng = random.Random(7)
    for attempt, ceiling in [(0, 0.1), (1, 0.2), (2, 0.4), (3, 0.8), (6, 1.0)]:
        delays = [policy.backoff(attempt, rng) for _ in range(200)]
        assert all(0 <= delay <= ceiling for delay in delays)
        assert max(delays) > ceiling * 0.8
