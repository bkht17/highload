"""Composition root: the only place that knows how the parts are assembled.

Both servers (and the benchmark) build the service through here, so the wiring is not duplicated.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from redis.asyncio import BlockingConnectionPool, Redis

from leaderboard.config import Settings
from leaderboard.idempotency import IdempotentScoreWriter
from leaderboard.periods import PeriodResolver
from leaderboard.ranking import TieBreakEncoder
from leaderboard.repository import LeaderboardRepository
from leaderboard.service import Clock, LeaderboardService, SystemClock


def build_service(
    redis: Redis, settings: Settings, clock: Clock | None = None
) -> LeaderboardService:
    return LeaderboardService(
        repository=LeaderboardRepository(redis),
        writer=IdempotentScoreWriter(redis, settings.idempotency_ttl),
        periods=PeriodResolver(settings.game_epoch),
        encoder=TieBreakEncoder(),
        clock=clock or SystemClock(),
    )


def connect_redis(settings: Settings) -> Redis:
    """A bounded pool: under a burst, requests wait for a free connection (up to the Redis
    timeout) instead of failing at once or opening an unlimited number of connections."""
    pool = BlockingConnectionPool.from_url(
        settings.redis_url,
        max_connections=settings.redis_max_connections,
        timeout=settings.redis_timeout,
        decode_responses=True,
        socket_timeout=settings.redis_timeout,
        socket_connect_timeout=settings.redis_timeout,
    )
    return Redis.from_pool(pool)


@asynccontextmanager
async def open_service(settings: Settings) -> AsyncIterator[LeaderboardService]:
    """Opens the Redis connection pool for the lifetime of a server and closes it afterwards."""
    redis = connect_redis(settings)
    try:
        yield build_service(redis, settings)
    finally:
        await redis.aclose()
