"""Resilience patterns of the service: rate limiting, circuit breaker, bulkhead, backoff.

Each protects something different:
- the rate limiter protects the service and Kafka from one game server sending too fast;
- the circuit breaker stops calling a dependency that keeps failing, so requests fail in
  microseconds instead of waiting for its timeout, and the dependency gets room to recover;
- the bulkhead caps how many requests may wait on one dependency at once, so a slow PostgreSQL
  cannot take every request slot of a process and starve the reads that only need Redis;
- backoff with full jitter spaces out retries so that clients do not retry in lockstep.
"""

import asyncio
import random
import time
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from enum import StrEnum

from prometheus_client import Counter, Gauge

from leaderboard.domain import DependencyUnavailableError, LeaderboardError, RateLimitedError

RATE_LIMITED = Counter(
    "leaderboard_rate_limited_total", "Requests refused by the rate limiter", ["operation"]
)
REJECTED = Counter(
    "leaderboard_rejected_total",
    "Calls refused without reaching a dependency",
    ["dependency", "reason"],
)
CIRCUIT_OPEN = Gauge(
    "leaderboard_circuit_open", "1 while the circuit breaker is open", ["dependency"]
)


def full_jitter_backoff(attempt: int, base: float, cap: float, rng: random.Random) -> float:
    """A random pause in [0, min(cap, base * 2**attempt)]. The randomness spreads the retries
    of many clients over time, so a recovering server is not hit by all of them at once."""
    return rng.uniform(0, min(cap, base * 2**attempt))


class TokenBucket:
    """`rate` tokens per second, at most `burst` saved up. A request takes one token."""

    def __init__(self, rate: float, burst: float, clock: Callable[[], float]) -> None:
        self._rate = rate
        self._burst = burst
        self._clock = clock
        self._tokens = burst
        self._updated = clock()

    def try_take(self) -> bool:
        now = self._clock()
        self._tokens = min(self._burst, self._tokens + (now - self._updated) * self._rate)
        self._updated = now
        if self._tokens < 1:
            return False
        self._tokens -= 1
        return True


class RateLimiter:
    """One token bucket per caller key (here: per game). The limit is per process: with N pods
    behind the load balancer a game gets up to N times `rate`, which is what scaling out is
    for; a cluster-wide limit would need a shared counter in Redis on every request."""

    def __init__(
        self,
        operation: str,
        rate: float,
        burst: float,
        max_keys: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._operation = operation
        self._rate = rate
        self._burst = burst
        self._max_keys = max_keys
        self._clock = clock
        self._buckets: OrderedDict[str, TokenBucket] = OrderedDict()

    def check(self, key: str) -> None:
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = TokenBucket(self._rate, self._burst, self._clock)
            self._buckets[key] = bucket
            if len(self._buckets) > self._max_keys:
                self._buckets.popitem(last=False)
        self._buckets.move_to_end(key)
        if not bucket.try_take():
            RATE_LIMITED.labels(self._operation).inc()
            raise RateLimitedError(f"{self._operation} rate limit exceeded for {key}")


class CircuitState(StrEnum):
    CLOSED = "closed"  # calls go through; consecutive failures are counted
    OPEN = "open"  # calls are refused at once until reset_timeout has passed
    HALF_OPEN = "half_open"  # one trial call decides: success closes, failure opens again


class CircuitBreaker:
    def __init__(
        self,
        dependency: str,
        failures: tuple[type[Exception], ...],
        failure_threshold: int,
        reset_timeout: float,
        call_timeout: float | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """`call_timeout` bounds each call, waiting for a pooled connection included. It must be
        shorter than the request budget: a call cancelled by the budget is not a failure the
        breaker can count, so a hung dependency would never open it."""
        self._dependency = dependency
        self._call_timeout = call_timeout
        self._failures = failures
        self._failure_threshold = failure_threshold
        self._reset_timeout = reset_timeout
        self._clock = clock
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at = 0.0

    @property
    def state(self) -> CircuitState:
        return self._state

    async def call[T](self, operation: Callable[[], Awaitable[T]]) -> T:
        self._before_call()
        try:
            async with asyncio.timeout(self._call_timeout):
                result = await operation()
        except (TimeoutError, *self._failures):
            self._record_failure()
            raise
        self._record_success()
        return result

    def _before_call(self) -> None:
        if self._state is CircuitState.CLOSED:
            return
        if (
            self._state is CircuitState.OPEN
            and self._clock() - self._opened_at >= self._reset_timeout
        ):
            self._state = CircuitState.HALF_OPEN  # this call is the trial
            return
        REJECTED.labels(self._dependency, "circuit_open").inc()
        raise DependencyUnavailableError(f"{self._dependency} circuit is open")

    def _record_failure(self) -> None:
        self._consecutive_failures += 1
        trial_failed = self._state is CircuitState.HALF_OPEN
        if trial_failed or self._consecutive_failures >= self._failure_threshold:
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()
            CIRCUIT_OPEN.labels(self._dependency).set(1)

    def _record_success(self) -> None:
        self._consecutive_failures = 0
        if self._state is not CircuitState.CLOSED:
            self._state = CircuitState.CLOSED
            CIRCUIT_OPEN.labels(self._dependency).set(0)


class Bulkhead:
    """At most `limit` concurrent calls to one dependency; the next one is refused at once
    (load shedding) instead of queueing behind the slow ones."""

    def __init__(
        self,
        dependency: str,
        limit: int,
        refusal: type[LeaderboardError] = DependencyUnavailableError,
    ) -> None:
        self._dependency = dependency
        self._limit = limit
        self._refusal = refusal
        self._in_use = 0

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        if self._in_use >= self._limit:
            REJECTED.labels(self._dependency, "bulkhead_full").inc()
            raise self._refusal(f"{self._dependency} is at its limit of {self._limit} calls")
        self._in_use += 1
        try:
            yield
        finally:
            self._in_use -= 1
