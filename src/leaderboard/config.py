"""Runtime settings, read once from environment variables."""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


@dataclass(frozen=True, slots=True)
class Settings:
    redis_url: str = "redis://localhost:6379/0"
    grpc_port: int = 50051
    http_port: int = 8000
    # Server-side budget for one request: twice the SIS #1 target of p99 < 50 ms in the service.
    # Past it the answer cannot fit the 200 ms end-to-end budget anyway. A client deadline can
    # only make it shorter.
    request_timeout: float = 0.1
    # Socket timeout for every Redis command (and for waiting for a pooled connection), so a
    # stuck Redis cannot hang a request. A ZSET command takes well under 1 ms, but in asyncio the
    # timeout also counts event-loop lag, and a Redis fork for an RDB snapshot pauses it too:
    # 50 ms once failed a whole burst of healthy requests. 80 ms still ends before the request
    # budget, so a dead Redis is reported as UNAVAILABLE rather than as a generic timeout.
    redis_timeout: float = 0.08
    redis_max_connections: int = 50
    # Writes go to the primary, reads to the replica; both through PgBouncer. Without a replica
    # URL the service reads from the primary.
    database_url: str = "postgresql://leaderboard:leaderboard@localhost:6442/leaderboard"
    database_replica_url: str | None = None
    # Same reasoning as the Redis timeout: a query of this workload takes about a millisecond,
    # and 80 ms still ends inside the 100 ms request budget.
    database_timeout: float = 0.08
    # Connections per pool and process. PgBouncer multiplexes all processes onto its own,
    # smaller pool of server connections.
    database_pool_size: int = 20
    idempotency_ttl: timedelta = timedelta(days=1)
    game_epoch: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    # SIS #4: the score log. The produce must be acknowledged inside the request budget; a
    # healthy broker acknowledges in a few milliseconds.
    kafka_bootstrap_servers: str = "localhost:9094"
    score_topic: str = "score-events"
    kafka_timeout: float = 0.08
    consumer_batch_size: int = 500
    # How long a consumer waits for a batch to fill; short, because it adds to the freshness lag.
    consumer_poll_ms: int = 50
    # SIS #1 caches: the Top-100 for 1 s (inside the 2 s freshness budget), names for 60 s.
    top_cache_ttl: float = 1.0
    names_cache_ttl: float = 60.0
    # SubmitScore per game and process: SIS #1 expects ~10K writes/s per Score Service instance
    # at the peak; a burst of two seconds absorbs the end of a tournament.
    write_rate_limit: float = 5000.0
    write_burst: float = 10000.0
    # Circuit breaker on PostgreSQL reads: open after 5 failures in a row, trial after 5 s.
    breaker_failure_threshold: int = 5
    breaker_reset_seconds: float = 5.0
    # Bulkhead: history queries waiting on PostgreSQL at once, per process (the pool size).
    history_concurrency: int = 20
    metrics_port: int = 9100
    # After SIGTERM: time for the readiness probe to notice NOT_SERVING and for Kubernetes to
    # remove the pod from the Service endpoints before the server stops taking calls.
    shutdown_drain_seconds: float = 0.0
    # Load shedding: requests one process works on at once; the next ones are refused at once.
    # A request takes about a millisecond of CPU, so 64 in flight is already ~64 ms of queue.
    max_inflight_requests: int = 64
    # See grpc_server._server_options: how often a client reconnects and is rebalanced.
    grpc_max_connection_age: float = 30.0

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Settings":
        defaults = cls()
        return cls(
            redis_url=env.get("REDIS_URL", defaults.redis_url),
            grpc_port=int(env.get("GRPC_PORT", defaults.grpc_port)),
            http_port=int(env.get("HTTP_PORT", defaults.http_port)),
            request_timeout=float(env.get("REQUEST_TIMEOUT_SECONDS", defaults.request_timeout)),
            redis_timeout=float(env.get("REDIS_TIMEOUT_SECONDS", defaults.redis_timeout)),
            redis_max_connections=int(
                env.get("REDIS_MAX_CONNECTIONS", defaults.redis_max_connections)
            ),
            database_url=env.get("DATABASE_URL", defaults.database_url),
            database_replica_url=env.get("DATABASE_REPLICA_URL", defaults.database_replica_url),
            database_timeout=float(env.get("DATABASE_TIMEOUT_SECONDS", defaults.database_timeout)),
            database_pool_size=int(env.get("DATABASE_POOL_SIZE", defaults.database_pool_size)),
            idempotency_ttl=timedelta(
                seconds=int(
                    env.get("IDEMPOTENCY_TTL_SECONDS", defaults.idempotency_ttl.total_seconds())
                )
            ),
            game_epoch=datetime.fromisoformat(
                env.get("GAME_EPOCH", defaults.game_epoch.isoformat())
            ),
            kafka_bootstrap_servers=env.get(
                "KAFKA_BOOTSTRAP_SERVERS", defaults.kafka_bootstrap_servers
            ),
            score_topic=env.get("SCORE_TOPIC", defaults.score_topic),
            kafka_timeout=float(env.get("KAFKA_TIMEOUT_SECONDS", defaults.kafka_timeout)),
            consumer_batch_size=int(env.get("CONSUMER_BATCH_SIZE", defaults.consumer_batch_size)),
            consumer_poll_ms=int(env.get("CONSUMER_POLL_MS", defaults.consumer_poll_ms)),
            top_cache_ttl=float(env.get("TOP_CACHE_TTL_SECONDS", defaults.top_cache_ttl)),
            names_cache_ttl=float(env.get("NAMES_CACHE_TTL_SECONDS", defaults.names_cache_ttl)),
            write_rate_limit=float(env.get("WRITE_RATE_LIMIT", defaults.write_rate_limit)),
            write_burst=float(env.get("WRITE_BURST", defaults.write_burst)),
            breaker_failure_threshold=int(
                env.get("BREAKER_FAILURE_THRESHOLD", defaults.breaker_failure_threshold)
            ),
            breaker_reset_seconds=float(
                env.get("BREAKER_RESET_SECONDS", defaults.breaker_reset_seconds)
            ),
            history_concurrency=int(env.get("HISTORY_CONCURRENCY", defaults.history_concurrency)),
            metrics_port=int(env.get("METRICS_PORT", defaults.metrics_port)),
            shutdown_drain_seconds=float(
                env.get("SHUTDOWN_DRAIN_SECONDS", defaults.shutdown_drain_seconds)
            ),
            max_inflight_requests=int(
                env.get("MAX_INFLIGHT_REQUESTS", defaults.max_inflight_requests)
            ),
            grpc_max_connection_age=float(
                env.get("GRPC_MAX_CONNECTION_AGE_SECONDS", defaults.grpc_max_connection_age)
            ),
        )
