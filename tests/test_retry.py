import random

import pytest

from leaderboard.clients.retry import Retrier, RetryPolicy


class TransientError(Exception):
    pass


class PermanentError(Exception):
    pass


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


class FlakyOperation:
    """Fails with the given errors one by one, then succeeds.

    A failed attempt uses up its whole timeout on the clock, like a call that timed out.
    """

    def __init__(self, *failures: Exception, clock: FakeClock | None = None) -> None:
        self._failures = list(failures)
        self._clock = clock
        self.timeouts: list[float] = []

    @property
    def calls(self) -> int:
        return len(self.timeouts)

    async def __call__(self, timeout: float) -> str:
        self.timeouts.append(timeout)
        if self._failures:
            if self._clock is not None:
                self._clock.now += timeout
            raise self._failures.pop(0)
        return "ok"


class RecordingSleep:
    def __init__(self, clock: FakeClock | None = None) -> None:
        self._clock = clock
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
        if self._clock is not None:
            self._clock.now += delay


def make_retrier(
    sleep: RecordingSleep,
    max_attempts: int = 3,
    policy: RetryPolicy | None = None,
    clock: FakeClock | None = None,
) -> Retrier:
    return Retrier(
        policy
        or RetryPolicy(
            max_attempts=max_attempts,
            attempt_timeout=1.0,
            total_timeout=10.0,
            base_delay=0.1,
            max_delay=1.0,
        ),
        is_retryable=lambda error: isinstance(error, TransientError),
        sleep=sleep,
        rng=random.Random(42),
        clock=clock or FakeClock(),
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


async def test_attempt_timeout_is_cut_to_what_is_left_of_the_total_timeout() -> None:
    clock = FakeClock()
    policy = RetryPolicy(
        max_attempts=3, attempt_timeout=0.15, total_timeout=0.4, base_delay=0.0, max_delay=0.0
    )
    operation = FlakyOperation(TransientError(), TransientError(), clock=clock)

    assert await make_retrier(RecordingSleep(clock), policy=policy, clock=clock).run(operation)
    assert operation.timeouts == pytest.approx([0.15, 0.15, 0.1])


async def test_no_retry_once_the_total_timeout_is_used_up() -> None:
    clock = FakeClock()
    sleep = RecordingSleep(clock)
    policy = RetryPolicy(
        max_attempts=3, attempt_timeout=0.4, total_timeout=0.4, base_delay=0.1, max_delay=0.1
    )
    operation = FlakyOperation(TransientError(), clock=clock)

    with pytest.raises(TransientError):
        await make_retrier(sleep, policy=policy, clock=clock).run(operation)
    assert operation.calls == 1
    assert sleep.delays == []


def test_backoff_grows_exponentially_and_is_capped() -> None:
    policy = RetryPolicy(base_delay=0.1, max_delay=1.0)
    rng = random.Random(7)
    for attempt, ceiling in [(0, 0.1), (1, 0.2), (2, 0.4), (3, 0.8), (6, 1.0)]:
        delays = [policy.backoff(attempt, rng) for _ in range(200)]
        assert all(0 <= delay <= ceiling for delay in delays)
        assert max(delays) > ceiling * 0.8
