"""Composition root: the only place that knows how the parts are assembled.

Both servers (and the benchmark) build the service through here, so the wiring is not duplicated.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import asyncpg
from redis.asyncio import BlockingConnectionPool, Redis
from redis.exceptions import RedisError

from leaderboard.config import Settings
from leaderboard.history import RECENT_SQL, RECORD_SQL, PostgresMatchHistory
from leaderboard.idempotency import IdempotentScoreWriter
from leaderboard.partitions import PartitionMaintainer
from leaderboard.periods import PeriodResolver
from leaderboard.players import USERNAMES_SQL, PostgresPlayerDirectory
from leaderboard.ranking import TieBreakEncoder
from leaderboard.repository import LeaderboardRepository
from leaderboard.service import (
    Clock,
    LeaderboardService,
    MatchHistory,
    PlayerDirectory,
    SystemClock,
)

# Failures of a store rather than of the request: the transports answer them with
# UNAVAILABLE / 503, which clients retry. OSError covers a refused or reset connection.
STORAGE_ERRORS: tuple[type[Exception], ...] = (
    RedisError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    OSError,
)
# What each pool runs, prepared on every new connection before it serves a request.
PRIMARY_STATEMENTS = (RECORD_SQL,)
REPLICA_STATEMENTS = (RECENT_SQL, USERNAMES_SQL)
# Opening a pool happens once, at start-up, where seconds are acceptable.
STARTUP_TIMEOUT_SECONDS = 30.0


def build_service(
    redis: Redis,
    history: MatchHistory,
    players: PlayerDirectory,
    settings: Settings,
    clock: Clock | None = None,
) -> LeaderboardService:
    return LeaderboardService(
        repository=LeaderboardRepository(redis),
        writer=IdempotentScoreWriter(redis, settings.idempotency_ttl),
        history=history,
        players=players,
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


def connect_postgres(url: str, settings: Settings, statements: tuple[str, ...]) -> asyncpg.Pool:
    """A pool of long-lived connections: a request borrows one instead of paying for a new
    connection (TCP handshake, SCRAM authentication, a new server backend) every time.

    The pool is warm before the first request: all connections open at start-up, and each one
    prepares the statements it will run. Preparing makes asyncpg look up the array types of the
    statements in the catalog (once per connection); left to the first request, that lookup took
    longer than the 100 ms request budget on a busy server. Through PgBouncer, idle connections
    cost the server nothing. command_timeout cancels a query once it outlives the budget."""

    async def prepare(connection: asyncpg.Connection) -> None:
        for statement in statements:
            await connection.prepare(statement, timeout=STARTUP_TIMEOUT_SECONDS)

    return asyncpg.create_pool(
        url,
        min_size=settings.database_pool_size,
        max_size=settings.database_pool_size,
        command_timeout=settings.database_timeout,
        init=prepare,
    )


@asynccontextmanager
async def open_service(settings: Settings) -> AsyncIterator[LeaderboardService]:
    """Opens the Redis and PostgreSQL pools for the lifetime of a server and closes them after."""
    redis = connect_redis(settings)
    try:
        replica_url = settings.database_replica_url or settings.database_url
        async with (
            connect_postgres(settings.database_url, settings, PRIMARY_STATEMENTS) as primary,
            connect_postgres(replica_url, settings, REPLICA_STATEMENTS) as replica,
        ):
            history = PostgresMatchHistory(primary, replica)
            clock = SystemClock()
            partitions = PartitionMaintainer(history, clock, STORAGE_ERRORS)
            await partitions.ensure()
            maintenance = asyncio.create_task(partitions.run())
            try:
                yield build_service(
                    redis, history, PostgresPlayerDirectory(replica), settings, clock
                )
            finally:
                maintenance.cancel()
                with suppress(asyncio.CancelledError):
                    await maintenance
    finally:
        await redis.aclose()
