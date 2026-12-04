"""Composition root: the only place that knows how the parts are assembled.

Both servers, both consumers and the benchmarks are built through here, so the wiring is not
duplicated.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import asyncpg
from aiokafka.errors import KafkaError
from redis.asyncio import BlockingConnectionPool, Redis
from redis.exceptions import RedisError

from leaderboard.cache import CachedPlayerDirectory, TtlCache
from leaderboard.config import Settings
from leaderboard.history import RECENT_SQL, RECORD_MANY_SQL, PostgresMatchHistory
from leaderboard.idempotency import IdempotencyGuard
from leaderboard.partitions import PartitionMaintainer
from leaderboard.periods import PeriodResolver
from leaderboard.players import USERNAMES_SQL, PostgresPlayerDirectory
from leaderboard.ports import (
    Clock,
    MatchHistoryReader,
    PlayerDirectory,
    Projection,
    ScoreLog,
    SystemClock,
)
from leaderboard.projections import PostgresProjection, RedisProjection
from leaderboard.protected import DegradingPlayerDirectory, ProtectedHistoryReader
from leaderboard.ranking import TieBreakEncoder
from leaderboard.repository import LeaderboardRepository
from leaderboard.resilience import Bulkhead, CircuitBreaker, RateLimiter
from leaderboard.scorelog import KafkaScoreLog, create_producer
from leaderboard.scoring import ScoreCalculator
from leaderboard.service import LeaderboardService

# Failures of a store rather than of the request: the transports answer them with
# UNAVAILABLE / 503, which clients retry, and the consumers retry them with backoff.
# OSError covers a refused or reset connection and TimeoutError.
STORAGE_ERRORS: tuple[type[Exception], ...] = (
    RedisError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    KafkaError,
    OSError,
)
# What each pool runs, prepared on every new connection before it serves a request.
PRIMARY_STATEMENTS = (RECORD_MANY_SQL,)
REPLICA_STATEMENTS = (RECENT_SQL, USERNAMES_SQL)
# Opening a pool happens once, at start-up, where seconds are acceptable.
STARTUP_TIMEOUT_SECONDS = 30.0
# A consumer writes batches of hundreds of matches: the per-request budget of the API does not
# apply, but a stuck store must still fail the batch so that it is retried.
BATCH_TIMEOUT_SECONDS = 5.0
TOP_CACHE_ENTRIES = 1_024
NAMES_CACHE_ENTRIES = 200_000


def build_service(
    redis: Redis,
    log: ScoreLog,
    history: MatchHistoryReader,
    players: PlayerDirectory,
    settings: Settings,
    clock: Clock | None = None,
) -> LeaderboardService:
    """Names and history share one circuit breaker: both are reads from the same replica.
    The degradation sits outside the names cache, so names missing during an outage are not
    cached for a minute after it."""
    breaker = CircuitBreaker(
        "postgres",
        failures=STORAGE_ERRORS,
        failure_threshold=settings.breaker_failure_threshold,
        reset_timeout=settings.breaker_reset_seconds,
        call_timeout=settings.database_timeout,
    )
    cached_players = CachedPlayerDirectory(players, settings.names_cache_ttl, NAMES_CACHE_ENTRIES)
    return LeaderboardService(
        repository=LeaderboardRepository(redis),
        guard=IdempotencyGuard(redis, settings.idempotency_ttl),
        log=log,
        history=ProtectedHistoryReader(
            history, breaker, Bulkhead("postgres", settings.history_concurrency)
        ),
        players=DegradingPlayerDirectory(cached_players, breaker, STORAGE_ERRORS),
        periods=PeriodResolver(settings.game_epoch),
        encoder=TieBreakEncoder(),
        clock=clock or SystemClock(),
        top_cache=TtlCache("top", settings.top_cache_ttl, TOP_CACHE_ENTRIES),
        write_limiter=RateLimiter("submit_score", settings.write_rate_limit, settings.write_burst),
    )


def connect_redis(settings: Settings, timeout: float | None = None) -> Redis:
    """A bounded pool: under a burst, requests wait for a free connection (up to the Redis
    timeout) instead of failing at once or opening an unlimited number of connections."""
    timeout = timeout or settings.redis_timeout
    pool = BlockingConnectionPool.from_url(
        settings.redis_url,
        max_connections=settings.redis_max_connections,
        timeout=timeout,
        decode_responses=True,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
    )
    return Redis.from_pool(pool)


def connect_postgres(
    url: str, settings: Settings, statements: tuple[str, ...], timeout: float | None = None
) -> asyncpg.Pool:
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
        command_timeout=timeout or settings.database_timeout,
        init=prepare,
    )


@asynccontextmanager
async def open_service(settings: Settings) -> AsyncIterator[LeaderboardService]:
    """The API process: Redis (rankings, match_id claims), the Kafka producer and the
    PostgreSQL replica (names, history). It never writes to PostgreSQL itself."""
    redis = connect_redis(settings)
    producer = create_producer(settings.kafka_bootstrap_servers)
    await producer.start()
    try:
        replica_url = settings.database_replica_url or settings.database_url
        async with connect_postgres(replica_url, settings, REPLICA_STATEMENTS) as replica:
            log = KafkaScoreLog(producer, settings.score_topic, settings.kafka_timeout)
            history = PostgresMatchHistory(replica, replica)
            players = PostgresPlayerDirectory(replica)
            yield build_service(redis, log, history, players, settings)
    finally:
        await producer.stop()
        await redis.aclose()


@asynccontextmanager
async def open_projection(settings: Settings, name: str) -> AsyncIterator[Projection]:
    """A consumer process: only the store its projection writes."""
    calculator = ScoreCalculator(PeriodResolver(settings.game_epoch), TieBreakEncoder())
    if name == "redis":
        redis = connect_redis(settings, timeout=BATCH_TIMEOUT_SECONDS)
        try:
            yield RedisProjection(LeaderboardRepository(redis), calculator)
        finally:
            await redis.aclose()
        return
    async with connect_postgres(
        settings.database_url, settings, PRIMARY_STATEMENTS, timeout=BATCH_TIMEOUT_SECONDS
    ) as primary:
        history = PostgresMatchHistory(primary, primary)
        partitions = PartitionMaintainer(history, SystemClock(), STORAGE_ERRORS)
        await partitions.ensure()
        maintenance = asyncio.create_task(partitions.run())
        try:
            yield PostgresProjection(history, calculator)
        finally:
            maintenance.cancel()
            with suppress(asyncio.CancelledError):
                await maintenance
