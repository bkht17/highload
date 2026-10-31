"""Timeouts and retries with exponential backoff and full jitter, shared by both clients.

Only transient failures are retried (server unavailable, deadline exceeded). Retrying
SubmitScore is safe because the server deduplicates by match_id.
"""

import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Defaults follow the SIS #1 latency budget: p99 < 200 ms end to end, < 50 ms in the service.

    One attempt may take 150 ms (the server gives up after 100 ms, plus network). All attempts
    and pauses together stay within 400 ms, so a slow call fails fast instead of piling up
    three full timeouts, and retries can at most triple the load on a struggling server.
    """

    max_attempts: int = 3
    attempt_timeout: float = 0.15
    total_timeout: float = 0.4
    base_delay: float = 0.02
    max_delay: float = 0.1

    def backoff(self, attempt: int, rng: random.Random) -> float:
        """Full jitter: a random pause in [0, min(max_delay, base_delay * 2**attempt)].

        The randomness spreads retries of many clients over time, so a recovering server is
        not hit by all of them at the same moment (thundering herd).
        """
        ceiling = min(self.max_delay, self.base_delay * 2**attempt)
        return rng.uniform(0, ceiling)


class Retrier:
    def __init__(
        self,
        policy: RetryPolicy,
        is_retryable: Callable[[Exception], bool],
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rng: random.Random | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._policy = policy
        self._is_retryable = is_retryable
        self._sleep = sleep
        self._rng = rng or random.Random()
        self._clock = clock

    async def run[T](self, attempt_call: Callable[[float], Awaitable[T]]) -> T:
        """Calls `attempt_call(timeout)` until it succeeds, fails permanently or time runs out.

        Every attempt gets `attempt_timeout`, cut down to what is left of `total_timeout`.
        A factory is taken instead of an awaitable because a coroutine can be awaited only once.
        """
        deadline = self._clock() + self._policy.total_timeout
        last_attempt = self._policy.max_attempts - 1
        for attempt in range(self._policy.max_attempts):
            remaining = deadline - self._clock()
            try:
                return await attempt_call(min(self._policy.attempt_timeout, remaining))
            except Exception as error:
                if attempt == last_attempt or not self._is_retryable(error):
                    raise
                pause = self._policy.backoff(attempt, self._rng)
                if self._clock() + pause >= deadline:
                    raise
                await self._sleep(pause)
        raise RuntimeError("RetryPolicy.max_attempts must be at least 1")
