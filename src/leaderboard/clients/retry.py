"""Retries with exponential backoff and full jitter, shared by the gRPC and REST clients.

Only transient failures are retried (server unavailable, deadline exceeded). Retrying
SubmitScore is safe because the server deduplicates by match_id.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay: float = 0.05
    max_delay: float = 1.0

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
    ) -> None:
        self._policy = policy
        self._is_retryable = is_retryable
        self._sleep = sleep
        self._rng = rng or random.Random()

    async def run[T](self, attempt_call: Callable[[], Awaitable[T]]) -> T:
        """Calls `attempt_call` until it succeeds, fails permanently or attempts run out.

        It takes a factory instead of an awaitable because a coroutine can be awaited only once.
        """
        last_attempt = self._policy.max_attempts - 1
        for attempt in range(self._policy.max_attempts):
            try:
                return await attempt_call()
            except Exception as error:
                if attempt == last_attempt or not self._is_retryable(error):
                    raise
                await self._sleep(self._policy.backoff(attempt, self._rng))
        raise RuntimeError("RetryPolicy.max_attempts must be at least 1")
